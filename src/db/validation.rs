/// Tag validation: read one sample from the PLC and store the result.
///
/// Used both by the CLI (sync `tag add`) and the server command worker
/// (control action `tag_add`). The read attempt is mandatory so that bad
/// addresses are flagged immediately per `docs/architecture.md`.
///
/// Behaviour:
/// - On read OK: writes `last_value_i`, `last_value_f`, `last_ts`,
///   clears `bad=0`, `bad_class=NULL`, `bad_detail=NULL`, sets
///   `last_ok_ts` on the PLC row.
/// - On read error: writes `bad=1`, `bad_class`, `bad_detail`,
///   `last_error_ts`, sets `last_error` on the PLC row.
///
/// Returns `(ok, value_i, value_f)`.
use crate::plc::client::PlcClient;
use crate::types::*;
use anyhow::Result;
use rusqlite::Connection;

/// PLCs named in a not-found message before it is cut short.
const PLC_NAMES_SHOWN: usize = 20;

/// "PLC 'X' not found", with the PLCs there are and, when a name differs
/// only in case, the one probably meant. Names are compared exactly
/// elsewhere, so this only points at the right one.
pub fn plc_not_found(conn: &Connection, name: &str) -> String {
    let names: Vec<String> = conn
        .prepare("SELECT name FROM plc ORDER BY name")
        .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
        .unwrap_or_default();
    let mut msg = format!("PLC '{name}' not found");
    let wanted = name.to_lowercase();
    if let Some(close) = names.iter().find(|n| n.to_lowercase() == wanted) {
        msg += &format!("; did you mean '{close}'?");
    }
    match names.len() {
        0 => msg += "; no PLCs yet, add one with plc-add",
        n if n <= PLC_NAMES_SHOWN => msg += &format!(" (PLCs: {})", names.join(", ")),
        n => {
            msg += &format!(
                " (PLCs: {}, and {} more)",
                names[..PLC_NAMES_SHOWN].join(", "),
                n - PLC_NAMES_SHOWN
            )
        }
    }
    msg
}

pub fn validate_tag(
    conn: &Connection,
    client: &mut dyn PlcClient,
    tag_id: i64,
) -> Result<ValidationResult> {
    // Load tag — includes bit_offset for Bool tags
    let (plc_id, db_num, byte_offset, bit_offset, byte_size, data_type_str): (
        i64,
        i64,
        i64,
        Option<i64>,
        i64,
        String,
    ) = conn.query_row(
        "SELECT plc_id, db_num, byte_offset, bit_offset, byte_size, data_type
             FROM tag WHERE id = ?1",
        rusqlite::params![tag_id],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Option<i64>>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?,
            ))
        },
    )?;

    let dt: DataType = data_type_str.parse().map_err(|e: String| {
        crate::types::coded(
            crate::types::ErrorCode::InvalidArgument,
            format!("invalid data_type '{data_type_str}': {e}"),
        )
    })?;
    let bit_off = bit_offset.map(|b| b as u8);

    let now = now_us();
    let read_result = client.read_db(db_num as u16, byte_offset as usize, byte_size as usize);

    match read_result {
        Ok(data) => {
            let (vi, vf) = crate::codec::decode_value(&data, dt, bit_off);
            conn.execute(
                "UPDATE tag
                 SET bad = 0,
                     bad_class = NULL,
                     bad_detail = NULL,
                     last_value_i = ?1,
                     last_value_f = ?2,
                     last_ts = ?3
                 WHERE id = ?4",
                rusqlite::params![vi, vf, now, tag_id],
            )?;
            conn.execute(
                "UPDATE plc SET last_ok_ts = ?1, last_error = NULL WHERE id = ?2",
                rusqlite::params![now, plc_id],
            )?;
            Ok(ValidationResult {
                ok: true,
                bad_class: None,
                detail: None,
                value_i: vi,
                value_f: vf,
                ts_us: now,
            })
        }
        Err(e) => {
            let bad_class = e.bad_class();
            let detail = e.detail().to_string();
            conn.execute(
                "UPDATE tag
                 SET bad = 1,
                     bad_class = ?1,
                     bad_detail = ?2,
                     last_error_ts = ?3
                 WHERE id = ?4",
                rusqlite::params![bad_class.to_string(), detail, now, tag_id],
            )?;
            conn.execute(
                "UPDATE plc SET last_error = ?1 WHERE id = ?2",
                rusqlite::params![detail, plc_id],
            )?;
            Ok(ValidationResult {
                ok: false,
                bad_class: Some(bad_class),
                detail: Some(detail),
                value_i: None,
                value_f: None,
                ts_us: now,
            })
        }
    }
}

/// Result of a tag validation attempt.
#[derive(Debug, Clone)]
pub struct ValidationResult {
    pub ok: bool,
    pub bad_class: Option<BadClass>,
    pub detail: Option<String>,
    pub value_i: Option<i64>,
    pub value_f: Option<f64>,
    pub ts_us: TimestampUs,
}

/// Insert a tag (and its metric_set membership) in the database,
/// then validate it via `client_arc`. Optionally schedule a config apply.
///
/// Used both by CLI sync mode (using a freshly created client) and by
/// the server command worker (using the in-process PLC registry).
pub struct InsertedTag {
    pub tag_id: i64,
    pub plc_id: i64,
    pub poll_group_id: i64,
    pub metric_set_id: i64,
}

/// Validate a metric set name for creation. Comma is rejected because set
/// lists and imports treat it as a separator; empty names cannot be addressed
/// on the command line.
pub fn validate_set_name(name: &str) -> Result<()> {
    if name.trim().is_empty() {
        return Err(coded(
            ErrorCode::InvalidArgument,
            "metric set name cannot be empty",
        ));
    }
    if name.contains(',') {
        return Err(coded(
            ErrorCode::InvalidArgument,
            format!("invalid metric set name '{name}': it cannot contain ','"),
        ));
    }
    Ok(())
}

pub fn insert_tag(
    conn: &Connection,
    plc_name: &str,
    name: &str,
    address: &S7Address,
    data_type: DataType,
    poll_group: &str,
    store_mode: &str,
    storage_hook: &str,
    value_role: &str,
    metric_set: Option<&str>,
) -> Result<InsertedTag> {
    let plc_id: i64 = conn
        .query_row(
            "SELECT id FROM plc WHERE name = ?1",
            rusqlite::params![plc_name],
            |row| row.get(0),
        )
        .map_err(|_| {
            crate::types::coded(
                crate::types::ErrorCode::NotFound,
                plc_not_found(conn, plc_name),
            )
        })?;

    // Validate only when the set would be created: existing sets with legacy
    // names must keep accepting tags.
    let set_name = metric_set.unwrap_or("default");
    let existing_set_id: Option<i64> = conn
        .query_row(
            "SELECT id FROM metric_set WHERE plc_id = ?1 AND name = ?2",
            rusqlite::params![plc_id, set_name],
            |row| row.get(0),
        )
        .ok();
    if existing_set_id.is_none() {
        validate_set_name(set_name)?;
    }

    let poll_group_id: i64 = match conn.query_row(
        "SELECT id FROM poll_group WHERE name = ?1",
        rusqlite::params![poll_group],
        |row| row.get(0),
    ) {
        Ok(id) => id,
        Err(_) => {
            let period = match poll_group {
                "fast" => 40,
                "medium" => 250,
                _ => 1000,
            };
            conn.execute(
                "INSERT INTO poll_group (name, period_ms) VALUES (?1, ?2)",
                rusqlite::params![poll_group, period],
            )?;
            conn.last_insert_rowid()
        }
    };

    let now = now_us();
    let byte_size = data_type.byte_size() as i64;
    let dt_str = data_type.to_string();
    let address_str = if let Some(bit) = address.bit_offset {
        format!("DB{}.DBX{}.{}", address.db_num, address.byte_offset, bit)
    } else {
        // The area the address was written with, so a bool on a DBB byte is not
        // stored as DBX<n> (which reads back as bit n of byte 0).
        let label = match address.area {
            Some(AddressArea::Word) => "W",
            Some(AddressArea::DWord) => "D",
            Some(AddressArea::Byte) => "B",
            Some(AddressArea::Bit) | None => byte_size_label(data_type),
        };
        format!("DB{}.DB{}{}", address.db_num, label, address.byte_offset)
    };

    // A DBW address is an unsigned word on S7; binding it to signed i16
    // silently misreports values above 32767 as negative. Warn (not error —
    // existing configs must keep working) and suggest u16.
    if word_i16_mismatch(address, data_type) {
        tracing::warn!(
            "tag '{name}': {address_str} (DBW word) bound to signed i16; values above 32767 read as negative, consider u16"
        );
    }

    conn.execute(
        "INSERT INTO tag
            (plc_id, name, address, db_num, byte_offset, bit_offset, byte_size, data_type,
             value_role, poll_group_id, store_mode, storage_hook, enabled, created_ts, updated_ts)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 1, ?13, ?13)",
        rusqlite::params![
            plc_id,
            name,
            address_str,
            address.db_num,
            address.byte_offset,
            address.bit_offset.map(|b| b as i64),
            byte_size,
            dt_str,
            value_role,
            poll_group_id,
            store_mode,
            storage_hook,
            now,
        ],
    )
    .map_err(|e| match e.sqlite_error_code() {
        // Tag names are unique per PLC: a second add is a conflict, not a fault.
        Some(rusqlite::ErrorCode::ConstraintViolation) => crate::types::coded(
            crate::types::ErrorCode::Conflict,
            format!("tag '{name}' already exists on PLC '{plc_name}': {e}"),
        ),
        _ => e.into(),
    })?;
    let tag_id = conn.last_insert_rowid();

    let metric_set_id: i64 = match existing_set_id {
        Some(id) => id,
        None => {
            conn.execute(
                "INSERT INTO metric_set (plc_id, name, enabled, created_ts, updated_ts)
                 VALUES (?1, ?2, 1, ?3, ?3)",
                rusqlite::params![plc_id, set_name, now],
            )?;
            conn.last_insert_rowid()
        }
    };

    conn.execute(
        "INSERT OR IGNORE INTO metric_set_tag (metric_set_id, tag_id, plc_id, created_ts)
         VALUES (?1, ?2, ?3, ?4)",
        rusqlite::params![metric_set_id, tag_id, plc_id, now],
    )?;

    Ok(InsertedTag {
        tag_id,
        plc_id,
        poll_group_id,
        metric_set_id,
    })
}

fn byte_size_label(dt: DataType) -> &'static str {
    match dt {
        DataType::Bool => "X",
        DataType::I16 | DataType::U16 => "W",
        DataType::I32 | DataType::U32 | DataType::F32 => "D",
    }
}

/// True when the address is a word (DBW) bound to signed i16 — a likely
/// sign-extension mistake on S7, where DBW words are unsigned.
pub(crate) fn word_i16_mismatch(address: &S7Address, data_type: DataType) -> bool {
    address.area == Some(AddressArea::Word) && data_type == DataType::I16
}

/// Warn if a tag's address and type disagree about signedness.
///
/// Shared by tag creation and tag update: the field case reached the bad
/// binding through configuration, and an update can produce it just as easily
/// as an insert — by moving an `i16` tag onto a `DBW` address, or by retyping a
/// `DBW` tag to `i16`.
pub(crate) fn warn_on_questionable_binding(name: &str, address_str: &str, data_type: DataType) {
    let Ok(address) = S7Address::parse(address_str) else {
        return;
    };
    if word_i16_mismatch(&address, data_type) {
        tracing::warn!(
            "tag '{name}': {address_str} (DBW word) bound to signed i16; \
             values above 32767 read as negative, consider u16"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plc::snap7::MockPlcClient;

    #[test]
    fn a_missing_plc_names_those_there_are_and_the_one_meant() {
        let conn = crate::db::schema::open_memory().unwrap();
        assert_eq!(
            plc_not_found(&conn, "line1"),
            "PLC 'line1' not found; no PLCs yet, add one with plc-add"
        );
        conn.execute_batch("INSERT INTO plc (name, host) VALUES ('plc2', 'h'), ('plc1', 'h')")
            .unwrap();
        assert_eq!(
            plc_not_found(&conn, "PLC2"),
            "PLC 'PLC2' not found; did you mean 'plc2'? (PLCs: plc1, plc2)"
        );
        assert_eq!(
            plc_not_found(&conn, "plc3"),
            "PLC 'plc3' not found (PLCs: plc1, plc2)"
        );
    }

    fn insert_tag(conn: &Connection, name: &str, dt: &str, db: i64, off: i64) -> i64 {
        conn.execute(
            "INSERT INTO plc (id, name, host) VALUES (1, 'test-plc', '127.0.0.1')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO poll_group (id, name, period_ms) VALUES (1, 'fast', 40)",
            [],
        )
        .unwrap();
        let byte_size: i64 = match dt {
            "bool" => 1,
            "i16" | "u16" => 2,
            _ => 4,
        };
        conn.execute(
            "INSERT INTO tag
                (plc_id, name, address, db_num, byte_offset, byte_size, data_type,
                 poll_group_id, store_mode, storage_hook, enabled, created_ts, updated_ts)
             VALUES (1, ?1, 'DB1.DBW0', ?2, ?3, ?4, ?5, 1, 'on_change', 'on_change', 1, 0, 0)",
            rusqlite::params![name, db, off, byte_size, dt],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    #[test]
    fn test_validate_tag_ok() {
        let conn = crate::db::schema::open_memory().unwrap();
        let tag_id = insert_tag(&conn, "T1", "i16", 1, 0);

        let mut mock = MockPlcClient::new("test");
        mock.connect().unwrap();
        mock.seed(1, 0, vec![0x00, 0x2A]);

        let res = validate_tag(&conn, &mut mock, tag_id).unwrap();
        assert!(res.ok);
        assert_eq!(res.value_i, Some(42));
        assert!(res.value_f.is_none());

        // Tag now marked good
        let bad: i64 = conn
            .query_row(
                "SELECT bad FROM tag WHERE id = ?1",
                rusqlite::params![tag_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(bad, 0);
        // PLC last_ok_ts updated
        let ts: i64 = conn
            .query_row("SELECT last_ok_ts FROM plc WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert!(ts > 0);
    }

    #[test]
    fn test_validate_tag_bad() {
        let conn = crate::db::schema::open_memory().unwrap();
        let tag_id = insert_tag(&conn, "T2", "i16", 1, 0);

        let mut mock = MockPlcClient::new("test");
        mock.connect().unwrap();
        mock.fail_reads_with(PlcError::AddressOutOfRange {
            address: "DB1@0".into(),
            detail: "out of range".into(),
        });

        let res = validate_tag(&conn, &mut mock, tag_id).unwrap();
        assert!(!res.ok);
        assert_eq!(res.bad_class, Some(BadClass::AddressOutOfRange));
        assert_eq!(res.detail.as_deref(), Some("out of range"));

        // Tag marked bad with class+detail
        let (bad, bc, bd): (i64, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT bad, bad_class, bad_detail FROM tag WHERE id = ?1",
                rusqlite::params![tag_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(bad, 1);
        assert_eq!(bc.as_deref(), Some("address_out_of_range"));
        assert_eq!(bd.as_deref(), Some("out of range"));

        // PLC last_error populated
        let err: String = conn
            .query_row("SELECT last_error FROM plc WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert!(!err.is_empty());
    }

    #[test]
    fn test_word_i16_mismatch_fires() {
        // DBW bound to signed i16 should warn (word is unsigned on S7).
        let addr = S7Address::parse("DB1.DBW0").unwrap();
        assert!(word_i16_mismatch(&addr, DataType::I16));
    }

    #[test]
    fn test_word_u16_no_mismatch() {
        // DBW bound to unsigned u16 is correct: no warning.
        let addr = S7Address::parse("DB1.DBW0").unwrap();
        assert!(!word_i16_mismatch(&addr, DataType::U16));
        // And a non-word address bound to i16 does not warn either.
        let dword = S7Address::parse("DB1.DBD0").unwrap();
        assert!(!word_i16_mismatch(&dword, DataType::I16));
    }

    #[test]
    fn test_invalid_type_error_lists_valid_names() {
        // The parser error must enumerate every accepted type name so the
        // operator knows what is valid (BUG-6).
        let err = "int".parse::<DataType>().unwrap_err();
        for name in DATA_TYPE_NAMES.split(", ") {
            assert!(
                err.contains(name),
                "error '{err}' should list valid type '{name}'"
            );
        }
        // The suggested u16 is what the warning points operators at.
        assert!("int".parse::<DataType>().is_err());
        assert!("i16".parse::<DataType>().is_ok());
        assert!("u16".parse::<DataType>().is_ok());
    }

    /// The address a new tag stores must name the same bytes it was given:
    /// it is what `tag-list`, exports and a later parse read back.
    #[test]
    fn a_new_tags_stored_address_parses_back_to_its_own_offset() {
        let conn = crate::db::schema::open_memory().unwrap();
        conn.execute_batch("INSERT INTO plc (name, host) VALUES ('p', 'h')")
            .unwrap();
        // (address given, type): a byte-wide flag read as bool, a wide type, a bit.
        let cases = [
            ("DB1.DBB5", DataType::Bool),
            ("DB1.DBW8", DataType::I16),
            ("DB1.DBD12", DataType::F32),
            ("DB1.DBX20.3", DataType::Bool),
            ("DB1.DBD30", DataType::I16),
        ];
        for (i, (addr, dt)) in cases.into_iter().enumerate() {
            let parsed = S7Address::parse(addr).unwrap();
            let name = format!("t{i}");
            super::insert_tag(
                &conn,
                "p",
                &name,
                &parsed,
                dt,
                "g",
                "on_change",
                "on_change",
                "state",
                None,
            )
            .unwrap();
            let (stored, off, bit): (String, usize, Option<u8>) = conn
                .query_row(
                    "SELECT address, byte_offset, bit_offset FROM tag WHERE name = ?1",
                    [&name],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            let back = S7Address::parse(&stored).unwrap();
            assert_eq!(
                (back.byte_offset, back.bit_offset),
                (off, bit),
                "{addr} as {dt:?} was stored as {stored}"
            );
            assert_eq!(off, parsed.byte_offset, "{addr}");
        }
    }

    #[test]
    fn validate_set_name_rejects_empty_and_comma() {
        assert!(super::validate_set_name("fast_set").is_ok());
        let empty = super::validate_set_name("  ").unwrap_err();
        assert_eq!(
            crate::types::error_code(&empty),
            Some(ErrorCode::InvalidArgument)
        );
        assert!(empty.to_string().contains("empty"), "{empty}");
        let comma = super::validate_set_name("a,b").unwrap_err();
        assert_eq!(
            crate::types::error_code(&comma),
            Some(ErrorCode::InvalidArgument)
        );
        assert!(comma.to_string().contains("','"), "{comma}");
    }

    #[test]
    fn insert_tag_validates_a_new_set_but_not_an_existing_one() {
        let conn = crate::db::schema::open_memory().unwrap();
        conn.execute_batch("INSERT INTO plc (name, host) VALUES ('p', 'h')")
            .unwrap();
        let addr = S7Address::parse("DB1.DBW0").unwrap();
        let bad = match super::insert_tag(
            &conn,
            "p",
            "t1",
            &addr,
            DataType::I16,
            "g",
            "on_change",
            "on_change",
            "state",
            Some("new,bad"),
        ) {
            Ok(_) => panic!("an invalid set name must be rejected"),
            Err(e) => e,
        };
        assert_eq!(
            crate::types::error_code(&bad),
            Some(ErrorCode::InvalidArgument)
        );
        let n: i64 = conn
            .query_row("SELECT COUNT(*) FROM tag WHERE name = 't1'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(n, 0, "a rejected set name must not leave a tag behind");

        // A set that already exists keeps working even with a legacy name.
        conn.execute(
            "INSERT INTO metric_set (plc_id, name, enabled, created_ts, updated_ts)
             VALUES (1, 'legacy,set', 0, 0, 0)",
            [],
        )
        .unwrap();
        let inserted = super::insert_tag(
            &conn,
            "p",
            "t2",
            &addr,
            DataType::I16,
            "g",
            "on_change",
            "on_change",
            "state",
            Some("legacy,set"),
        )
        .unwrap();
        assert!(inserted.metric_set_id > 0);
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM metric_set_tag WHERE tag_id = ?1",
                rusqlite::params![inserted.tag_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1);
    }
}
