//! Poller spawn helpers: plan-building and per-(plc,poll_group) poller launch.

use rusqlite::Connection;
use std::sync::mpsc::Sender;
use std::sync::Arc;
use tracing::{debug, info};

use crate::engine::plan::build_plan;
use crate::engine::poller::{spawn_poller, OverrunMode};
use crate::engine::registry::{PduCache, PlcRegistry, PollerRegistry, SampleBatch};
use crate::health::CollectorHealth;
use crate::types::*;

/// Spawn a poller for one (plc, poll_group) pair.
///
/// Returns `Ok(false)` when the group has no active tags left, so callers that
/// supervise pollers can tell "nothing to poll" from "poller running" instead
/// of retrying a group that no longer exists.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_one_poller(
    plcs: &PlcRegistry,
    pollers: &PollerRegistry,
    pdu_cache: &PduCache,
    sample_tx: &Sender<SampleBatch>,
    health: &Arc<CollectorHealth>,
    conn: &Connection,
    plc_id: i64,
    plc_name: &str,
    pg_id: i64,
    period_ms: u64,
    overrun_mode: OverrunMode,
) -> Result<bool, anyhow::Error> {
    // Build plan
    let tags = load_active_tags(conn, plc_id, pg_id)?;
    if tags.is_empty() {
        debug!("PLC {} group {}: no active tags, skipping", plc_name, pg_id);
        return Ok(false);
    }

    // Get client
    let client = {
        let reg = plcs.lock();
        reg.get(&plc_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("PLC {plc_id} not in registry"))?
    };

    // The size the connection last negotiated wins over the cache: the cache
    // is filled once at startup and holds the 240 default for a PLC that was
    // offline then.
    let pdu_payload = {
        let mut cache = pdu_cache.lock();
        let pdu = client
            .negotiated_pdu()
            .or_else(|| cache.get(&plc_id).copied())
            .unwrap_or(240);
        cache.insert(plc_id, pdu);
        pdu
    };
    let max_gap = 8;
    let plan = build_plan(plc_id, pg_id, &tags, pdu_payload, max_gap);

    // Spawn
    let group_health = health.group(plc_id, pg_id, plc_name, period_ms);
    let mut handle = spawn_poller(
        plc_id,
        plc_name.to_string(),
        period_ms,
        plan,
        tags,
        client,
        sample_tx.clone(),
        overrun_mode,
        group_health,
    );
    handle.pdu = pdu_payload;

    // Store. Stop any existing poller for this key first: a respawn (e.g. from
    // a config-apply after tag-add) must not leave the previous thread running,
    // or two pollers would poll the same (plc, group) — doubling PLC load and
    // colliding on poll_cycle's UNIQUE(dataset_id, poll_group_id, seq).
    {
        let mut reg = pollers.lock();
        if let Some(old) = reg.insert((plc_id, pg_id), handle) {
            old.stop();
        }
    }
    info!(
        "poller started for PLC {} group {} (period={}ms)",
        plc_name, pg_id, period_ms
    );
    Ok(true)
}

/// The pollers the database asks for: every (plc, poll group) with at least
/// one enabled, non-bad tag in an enabled metric set, on a PLC with an active
/// dataset. A dataset started for named sets (`dataset_metric_set`) asks only
/// for those sets' groups, as `collection-start --sets` started them. Rows are
/// `(plc_id, plc_name, poll_group_id, period_ms)`.
pub(crate) fn desired_pollers(
    conn: &Connection,
) -> Result<Vec<(i64, String, i64, u64)>, anyhow::Error> {
    let mut stmt = conn.prepare(
        "SELECT DISTINCT d.plc_id, p.name, pg.id, pg.period_ms
         FROM dataset d
         JOIN plc p              ON p.id = d.plc_id
         JOIN tag t             ON t.plc_id = d.plc_id
         JOIN poll_group pg     ON pg.id = t.poll_group_id
         JOIN metric_set_tag mst ON mst.tag_id = t.id
         JOIN metric_set ms     ON ms.id = mst.metric_set_id
         WHERE d.state = 'active'
           AND t.enabled = 1
           AND t.bad = 0
           AND ms.enabled = 1
           AND (NOT EXISTS (SELECT 1 FROM dataset_metric_set dms WHERE dms.dataset_id = d.id)
                OR ms.id IN (SELECT dms.metric_set_id FROM dataset_metric_set dms
                             WHERE dms.dataset_id = d.id))
         ORDER BY d.plc_id, pg.id",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, u64>(3)?,
            ))
        })?
        .filter_map(|r| r.ok())
        .collect();
    Ok(rows)
}

/// Sorted ids of the tags a poller for this (plc, poll group) would read now.
pub(crate) fn active_tag_ids(
    conn: &Connection,
    plc_id: i64,
    pg_id: i64,
) -> Result<Vec<i64>, anyhow::Error> {
    let mut ids: Vec<i64> = load_active_tags(conn, plc_id, pg_id)?
        .iter()
        .map(|t| t.id)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}

/// Load enabled, non-bad tags for a PLC + poll group from enabled metric sets.
fn load_active_tags(
    conn: &Connection,
    plc_id: i64,
    pg_id: i64,
) -> Result<Vec<TagRow>, anyhow::Error> {
    let mut stmt = conn.prepare(
        "SELECT DISTINCT t.id, t.plc_id, t.name, t.address,
                t.db_num, t.byte_offset, t.bit_offset,
                t.byte_size, t.data_type, t.poll_group_id,
                t.store_mode, t.storage_hook, t.hook_params_json,
                t.enabled, t.bad, t.bad_class, t.bad_detail
         FROM tag t
         JOIN metric_set_tag mst ON mst.tag_id = t.id
         JOIN metric_set ms ON ms.id = mst.metric_set_id
         WHERE t.plc_id = ?1
           AND t.poll_group_id = ?2
           AND t.enabled = 1
           AND t.bad = 0
           AND ms.enabled = 1
         ORDER BY t.db_num, t.byte_offset",
    )?;

    let tags: Vec<TagRow> = stmt
        .query_map(rusqlite::params![plc_id, pg_id], |row| {
            let data_type_str: String = row.get(8)?;
            let store_mode_str: String = row.get(10)?;
            let storage_hook_str: String = row.get(11)?;
            let bad_class_str: Option<String> = row.get(15)?;

            Ok(TagRow {
                id: row.get(0)?,
                plc_id: row.get(1)?,
                name: row.get(2)?,
                address: row.get(3)?,
                db_num: row.get(4)?,
                byte_offset: row.get(5)?,
                bit_offset: row.get(6)?,
                byte_size: row.get(7)?,
                data_type: data_type_str.parse::<DataType>().map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        8,
                        rusqlite::types::Type::Text,
                        std::io::Error::new(std::io::ErrorKind::InvalidData, e).into(),
                    )
                })?,
                poll_group_id: row.get(9)?,
                store_mode: store_mode_str.parse::<StoreMode>().map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        10,
                        rusqlite::types::Type::Text,
                        std::io::Error::new(std::io::ErrorKind::InvalidData, e).into(),
                    )
                })?,
                storage_hook: storage_hook_str.parse::<StorageHook>().map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        11,
                        rusqlite::types::Type::Text,
                        std::io::Error::new(std::io::ErrorKind::InvalidData, e).into(),
                    )
                })?,
                hook_params_json: row.get(12)?,
                enabled: row.get(13)?,
                bad: row.get(14)?,
                bad_class: bad_class_str.and_then(|s| s.parse::<BadClass>().ok()),
                bad_detail: row.get(16)?,
            })
        })?
        .filter_map(|r| r.ok())
        .collect();

    Ok(tags)
}
