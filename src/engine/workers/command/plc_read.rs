//! PlcRead command handler.

use rusqlite::Connection;
use std::sync::Arc;

use crate::engine::registry::PlcRegistry;
use crate::engine::snapshot::Snapshot;
use crate::plc::client::PlcClient;
use crate::types::*;

pub(super) fn execute_plc_read(
    conn: &Connection,
    plcs: &PlcRegistry,
    snapshot: &Arc<Snapshot>,
    cmd_id: i64,
    req: &serde_json::Value,
) -> Result<(bool, String), anyhow::Error> {
    let action = req["action"].as_str().unwrap_or("read");
    let plc_name = req["plc"].as_str().unwrap_or("");

    // Get plc_id from name
    let plc_id: i64 = conn
        .query_row(
            "SELECT id FROM plc WHERE name = ?1",
            rusqlite::params![plc_name],
            |row| row.get(0),
        )
        .map_err(|_| {
            crate::types::coded(
                crate::types::ErrorCode::NotFound,
                crate::db::validation::plc_not_found(conn, plc_name),
            )
        })?;

    // Get a handle from the registry. Interactive reads preempt pollers so an
    // ad-hoc `read` doesn't wait behind a polling sweep on the same PLC.
    let mut client = {
        let reg = plcs.lock();
        reg.get(&plc_id)
            .map(|h| h.with_priority(crate::plc::PRIORITY_INTERACTIVE))
            .ok_or_else(|| {
                crate::types::coded(
                    crate::types::ErrorCode::PlcError,
                    format!("PLC {plc_id} client not registered"),
                )
            })?
    };

    match action {
        "read_raw" => {
            let db: u16 = req["db"].as_i64().ok_or_else(|| {
                crate::types::coded(crate::types::ErrorCode::InvalidArgument, "missing db")
            })? as u16;
            let start: usize = req["start"].as_i64().ok_or_else(|| {
                crate::types::coded(crate::types::ErrorCode::InvalidArgument, "missing start")
            })? as usize;
            let len: usize = req["len"].as_i64().ok_or_else(|| {
                crate::types::coded(crate::types::ErrorCode::InvalidArgument, "missing len")
            })? as usize;
            let format_str = req["format"].as_str().unwrap_or("hex");

            let data = client
                .read_db(db, start, len)
                .map_err(|e| map_read_raw_error(db, start, len, e))?;
            let ts = now_us();

            // Format the output
            let json_result = match format_str {
                "hex" | "raw" => {
                    let hex_str: String = data.iter().map(|b| format!("{b:02x}")).collect();
                    serde_json::json!({
                        "command_id": cmd_id,
                        "ok": true,
                        "plc": plc_name,
                        "db": db,
                        "start": start,
                        "len": len,
                        "ts_us": ts,
                        "bytes_hex": hex_str,
                        "format": format_str,
                    })
                }
                "dec" => {
                    let dec_vals: Vec<String> = data.iter().map(|b| format!("{b}")).collect();
                    serde_json::json!({
                        "command_id": cmd_id,
                        "ok": true,
                        "plc": plc_name,
                        "db": db,
                        "start": start,
                        "len": len,
                        "ts_us": ts,
                        "bytes_raw": data,
                        "bytes_dec": dec_vals,
                        "format": format_str,
                    })
                }
                _ => {
                    serde_json::json!({
                        "command_id": cmd_id,
                        "ok": true,
                        "plc": plc_name,
                        "db": db,
                        "start": start,
                        "len": len,
                        "ts_us": ts,
                        "bytes_raw": data,
                        "format": "json",
                    })
                }
            };

            // Save raw probe if requested
            if req
                .get("save_probe")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                let ds_id: Option<i64> = conn
                    .query_row(
                        "SELECT id FROM dataset WHERE plc_id = ?1 AND state = 'active' LIMIT 1",
                        rusqlite::params![plc_id],
                        |row| row.get(0),
                    )
                    .ok();
                let now = ts;
                conn.execute(
                    "INSERT INTO raw_probe (dataset_id, plc_id, db_num, byte_offset, byte_len, ts, bytes)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    rusqlite::params![
                        ds_id, plc_id, db, start, len as i64, now, data,
                    ],
                )?;
            }

            Ok((true, json_result.to_string()))
        }
        _ => {
            // Default typed one-off read (action = "read" or unspecified)
            let address = req["address"].as_str().unwrap_or("");
            let data_type = req["data_type"].as_str().unwrap_or("");

            let dt: DataType = data_type.parse().map_err(|e: String| {
                crate::types::coded(
                    crate::types::ErrorCode::InvalidArgument,
                    format!("invalid data type: {e}"),
                )
            })?;
            let addr = S7Address::parse(address).map_err(|e| {
                crate::types::coded(
                    crate::types::ErrorCode::InvalidAddress,
                    format!("invalid address: {e}"),
                )
            })?;

            let data = client.read_db(addr.db_num, addr.byte_offset, dt.byte_size())?;

            // Decode. A bool is one bit of the byte read; without the bit
            // from the address it decoded as "byte != 0".
            let (vi, vf) = crate::codec::decode_value(&data, dt, addr.bit_offset);

            // Update snapshot (negative tag_id = ephemeral one-off read)
            snapshot.update(-cmd_id, plc_id, "", address, dt, vi, vf, now_us());

            let json_result = serde_json::json!({
                "command_id": cmd_id,
                "ok": true,
                "value_i": vi,
                "value_f": vf.map(crate::codec::f64_json),
                "ts_us": now_us(),
            });

            Ok((true, json_result.to_string()))
        }
    }
}

/// `read-raw` knows the DB/offset it asked for, so an out-of-range rejection
/// without an address still names the requested range, and is a request error
/// (`invalid_address`, not retryable) rather than a link/PLC failure.
fn map_read_raw_error(db: u16, start: usize, len: usize, e: PlcError) -> anyhow::Error {
    match e {
        PlcError::AddressOutOfRange { address, detail } => {
            let address = if address.is_empty() {
                format!("DB{db}.DBB{start} (len {len})")
            } else {
                address
            };
            coded(
                ErrorCode::InvalidAddress,
                PlcError::AddressOutOfRange { address, detail }.to_string(),
            )
        }
        other => anyhow::Error::new(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_raw_out_of_range_names_the_requested_range_as_invalid_address() {
        let e = map_read_raw_error(
            5,
            10,
            4,
            PlcError::AddressOutOfRange {
                address: String::new(),
                detail: "DB not found".into(),
            },
        );
        assert_eq!(error_code(&e), Some(ErrorCode::InvalidAddress));
        assert_eq!(
            e.to_string(),
            "address DB5.DBB10 (len 4) out of range: DB not found"
        );
    }

    #[test]
    fn read_raw_keeps_a_known_address_and_other_errors_stay_plc_errors() {
        let known = map_read_raw_error(
            5,
            10,
            4,
            PlcError::AddressOutOfRange {
                address: "DB5@10".into(),
                detail: "out of range".into(),
            },
        );
        assert_eq!(error_code(&known), Some(ErrorCode::InvalidAddress));
        assert!(known.to_string().contains("address DB5@10 out of range"));
        let timeout = map_read_raw_error(5, 10, 4, PlcError::Timeout("slow".into()));
        assert_eq!(error_code(&timeout), None);
        assert_eq!(timeout.to_string(), "timeout: slow");
    }
}
