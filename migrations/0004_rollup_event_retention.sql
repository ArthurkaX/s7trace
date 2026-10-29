-- 0004: retention horizons for sample_rollup and event_marker.
--
-- Until now only samples, poll_cycle and read_span were pruned, so rollups and
-- event markers (which also hold the state_duration intervals) grew for as long
-- as collection ran.
--
-- Rollups get their own horizon because they are the compact long-term form of
-- the samples, so a site can keep them longer than the raw samples. Event
-- markers (lifecycle markers, notes, missing_increment and state_duration
-- events) are small but unbounded. Both default to two months (60 days), one
-- setting each, on new and existing databases alike; a site that wants longer
-- history raises them with history-policy. 0 keeps forever and is stored as
-- NULL like the other cutoffs.
--
-- Pure additions to the policy row: no data is rewritten, the first retention
-- pass after the upgrade deletes rollups and events older than 60 days, in
-- small batches.

BEGIN;

ALTER TABLE history_cleanup_policy ADD COLUMN rollup_cutoff_days INTEGER;
ALTER TABLE history_cleanup_policy ADD COLUMN event_cutoff_days INTEGER;

UPDATE history_cleanup_policy
SET rollup_cutoff_days = 60, event_cutoff_days = 60
WHERE poll_group_id IS NULL;

UPDATE schema_meta SET value = '4' WHERE key = 'schema_version';

COMMIT;
