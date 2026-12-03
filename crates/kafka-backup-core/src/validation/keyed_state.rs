//! Disk-backed latest-per-key comparison for compacted partitions.

use serde_json::{json, Value};
use sqlx::{Connection, SqliteConnection};

use super::message_count::scan_partition_with_index;
use super::policy::TopicPolicy;
use crate::kafka::PartitionFetcher;
use crate::manifest::{BackupRecord, PartitionBackup};
use crate::restore::helpers::{
    filter_records_by_time, read_segment, segments_in_offset_order, OverlapGuard,
};
use crate::storage::StorageBackend;
use crate::{Error, Result};

pub(super) struct StateIndex {
    connection: SqliteConnection,
    _directory: tempfile::TempDir,
}

impl StateIndex {
    pub(super) async fn new() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(directory.path().join("state.sqlite"))
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Delete);
        let mut connection = SqliteConnection::connect_with(&options).await?;
        sqlx::query(
            "CREATE TABLE state (side INTEGER NOT NULL, key BLOB NOT NULL,
             offset INTEGER NOT NULL, value BLOB, PRIMARY KEY(side,key)) WITHOUT ROWID",
        )
        .execute(&mut connection)
        .await?;
        Ok(Self {
            connection,
            _directory: directory,
        })
    }

    pub(super) async fn insert(&mut self, side: i32, records: &[BackupRecord]) -> Result<u64> {
        let mut null_keys = 0;
        let mut transaction = self.connection.begin().await?;
        for record in records {
            let Some(key) = &record.key else {
                null_keys += 1;
                continue;
            };
            sqlx::query(
                "INSERT INTO state(side,key,offset,value) VALUES(?,?,?,?)
                 ON CONFLICT(side,key) DO UPDATE SET offset=excluded.offset,value=excluded.value
                 WHERE excluded.offset > state.offset",
            )
            .bind(side)
            .bind(key)
            .bind(record.offset)
            .bind(&record.value)
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;
        Ok(null_keys)
    }

    async fn difference(&mut self) -> Result<(i64, i64, i64, i64, i64)> {
        let (archive_keys,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM state WHERE side=0 AND value IS NOT NULL")
                .fetch_one(&mut self.connection)
                .await?;
        let (target_keys,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM state WHERE side=1 AND value IS NOT NULL")
                .fetch_one(&mut self.connection)
                .await?;
        let (missing_target,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM state a LEFT JOIN state b ON b.side=1 AND a.key=b.key
             WHERE a.side=0 AND a.value IS NOT NULL AND b.value IS NULL",
        )
        .fetch_one(&mut self.connection)
        .await?;
        let (missing_archive,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM state b LEFT JOIN state a ON a.side=0 AND a.key=b.key
             WHERE b.side=1 AND b.value IS NOT NULL AND a.value IS NULL",
        )
        .fetch_one(&mut self.connection)
        .await?;
        let (changed,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM state a JOIN state b ON b.side=1 AND a.key=b.key
             WHERE a.side=0 AND a.value IS NOT NULL AND b.value IS NOT NULL AND a.value<>b.value",
        )
        .fetch_one(&mut self.connection)
        .await?;
        Ok((
            archive_keys,
            target_keys,
            missing_target,
            missing_archive,
            changed,
        ))
    }

    async fn potentially_retained_out_keys(
        &mut self,
        earliest: i64,
        same_source: bool,
    ) -> Result<i64> {
        let (count,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM state a LEFT JOIN state b ON b.side=1 AND a.key=b.key
             WHERE a.side=0 AND a.value IS NOT NULL AND b.key IS NULL
               AND (NOT ? OR a.offset < ?)",
        )
        .bind(same_source)
        .bind(earliest)
        .fetch_one(&mut self.connection)
        .await?;
        Ok(count)
    }

    async fn conflicting_source_values(&mut self) -> Result<i64> {
        let (count,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM state a JOIN state b ON b.side=1 AND a.key=b.key
             WHERE a.side=0 AND a.offset=b.offset AND a.value IS NOT b.value",
        )
        .fetch_one(&mut self.connection)
        .await?;
        Ok(count)
    }
}

pub(super) async fn compare(
    fetcher: &dyn PartitionFetcher,
    storage: &dyn StorageBackend,
    topic: &str,
    partition: &PartitionBackup,
    policy: &TopicPolicy,
    pitr_timestamp: Option<i64>,
    same_source: bool,
) -> Value {
    let mut row = json!({
        "partition": partition.partition_id, "validation_method": "latest_key_value_state",
        "manifest_count": partition.segments.iter().map(|s| s.record_count).sum::<i64>(),
        "archive_start_offset": partition.segments.iter().map(|s| s.start_offset).min(),
        "archive_end_offset": partition.segments.iter().map(|s| s.end_offset).max(),
        "expected": null, "observed": null, "scan_complete": false, "outcome": "FAILED",
        "fail_threshold_applies": false,
    });
    let result: Result<()> = async {
        if !partition.gaps.is_empty() {
            return Err(Error::Config(format!("{topic}:{}: archive has known data-loss gaps", partition.partition_id)));
        }
        let mut index = StateIndex::new().await?;
        let mut overlap = OverlapGuard::default();
        let options = crate::config::RestoreOptions { time_window_end: pitr_timestamp, ..Default::default() };
        let mut archive_count = 0;
        let mut null_keys = 0;
        for segment in segments_in_offset_order(&partition.segments) {
            if !segment.overlaps_time_window(None, pitr_timestamp) {
                continue;
            }
            let mut records = read_segment(storage, segment).await?;
            if records.len() as i64 != segment.record_count {
                return Err(Error::Config(format!("{}: decoded record count does not match manifest", segment.key)));
            }
            overlap.skip_restored(&mut records);
            let records = filter_records_by_time(records, &options);
            archive_count += records.len() as i64;
            null_keys += index.insert(0, &records).await?;
        }
        row["expected"] = json!(archive_count);
        let scan = scan_partition_with_index(fetcher, topic, partition.partition_id, Some(&mut index)).await;
        row["observed"] = json!(scan.observed);
        row["target_start_offset"] = json!(scan.start);
        row["target_end_offset"] = json!(scan.end);
        row["scan_reached_offset"] = json!(scan.reached);
        row["high_watermark"] = json!(scan.high_watermark);
        row["last_stable_offset"] = json!(scan.last_stable_offset);
        if let Some(error) = scan.error {
            return Err(Error::Config(error));
        }
        null_keys += scan.null_keys;
        let (archive_keys, target_keys, missing_target, missing_archive, changed) = index.difference().await?;
        row["archive_live_keys"] = json!(archive_keys);
        row["target_live_keys"] = json!(target_keys);
        row["missing_target_keys"] = json!(missing_target);
        row["missing_archive_keys"] = json!(missing_archive);
        row["changed_values"] = json!(changed);
        row["null_key_records"] = json!(null_keys);
        row["scan_complete"] = json!(true);
        let mismatched = missing_target + missing_archive + changed > 0;
        let mut reasons = Vec::new();
        if policy.drifted() {
            reasons.push("archive and target cleanup policies differ");
        }
        if null_keys > 0 {
            reasons.push("null-key historical records cannot establish keyed state");
        }
        if !partition.pruned.is_empty() {
            reasons.push("archive history has intentionally pruned ranges");
        }
        if same_source && pitr_timestamp.is_some() {
            reasons.push("PITR archive selection is not a historical snapshot of the current target");
        }
        let archive_end = partition.snapshot_end_offset.or_else(|| partition.reach().and_then(|offset| offset.checked_add(1)));
        row["archive_snapshot_end_offset"] = json!(archive_end);
        if same_source && archive_end.is_some() && archive_end != scan.end {
            reasons.push("live source and archive snapshot boundaries differ; updates or expired tombstones may explain state drift");
        }
        let mut ambiguous_missing_target = 0;
        if let Some(earliest) = scan.start.filter(|&offset| offset > 0) {
            if missing_target > 0 && policy.target.effective.has_delete() {
                ambiguous_missing_target = index.potentially_retained_out_keys(earliest, same_source).await?;
                if ambiguous_missing_target > 0 {
                    reasons.push("compact,delete retention may have removed archive-only keys below the retained log start");
                }
            }
        }
        row["potentially_retained_out_keys"] = json!(ambiguous_missing_target);
        let conflicts = if same_source && mismatched {
            index.conflicting_source_values().await?
        } else {
            0
        };
        row["conflicting_source_values"] = json!(conflicts);
        let mismatch_without_retention_explanation =
            missing_archive > 0 || changed > 0 || missing_target > ambiguous_missing_target;
        let retention_only = reasons.len() == 1 && ambiguous_missing_target > 0;
        row["inconclusive_reasons"] = json!(reasons);
        row["outcome"] = json!(if conflicts > 0 || (retention_only && mismatch_without_retention_explanation) {
            "FAILED"
        } else if reasons.is_empty() {
            if mismatched { "FAILED" } else { "PASSED" }
        } else { "WARNING" });
        row["delta"] = row["observed"].as_i64().map(|n| json!(n - archive_count)).unwrap_or(Value::Null);
        row["delta_percentage"] = if archive_count == 0 {
            if scan.observed == Some(0) { json!(0.0) } else { Value::Null }
        } else {
            json!(row["delta"].as_i64().map(|d| d as f64 / archive_count as f64 * 100.0))
        };
        Ok(())
    }.await;
    if let Err(error) = result {
        row["error"] = json!(error.to_string());
        row["outcome"] = json!("FAILED");
    }
    row
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(key: Option<&[u8]>, value: Option<&[u8]>, offset: i64) -> BackupRecord {
        BackupRecord {
            key: key.map(Vec::from),
            value: value.map(Vec::from),
            offset,
            timestamp: -offset,
            headers: vec![],
        }
    }

    #[tokio::test]
    async fn state_uses_offset_not_timestamp_and_handles_expired_tombstones() {
        let mut index = StateIndex::new().await.unwrap();
        index
            .insert(
                0,
                &[
                    record(Some(b"k"), Some(b"old"), 0),
                    record(Some(b"k"), Some(b"new"), 2),
                    record(Some(b"deleted"), Some(b"old"), 3),
                    record(Some(b"deleted"), None, 4),
                    record(Some(b""), Some(b""), 5),
                ],
            )
            .await
            .unwrap();
        index
            .insert(
                1,
                &[
                    record(Some(b"k"), Some(b"new"), 0),
                    record(Some(b""), Some(b""), 1),
                ],
            )
            .await
            .unwrap();
        assert_eq!(index.difference().await.unwrap(), (2, 2, 0, 0, 0));
        index
            .insert(1, &[record(Some(b"k"), Some(b"corrupt"), 3)])
            .await
            .unwrap();
        assert_eq!(index.difference().await.unwrap(), (2, 2, 0, 0, 1));
    }

    #[tokio::test]
    async fn equal_cardinalities_do_not_hide_missing_keys_or_null_values() {
        let mut index = StateIndex::new().await.unwrap();
        index
            .insert(0, &[record(Some(b"a"), Some(b""), 1)])
            .await
            .unwrap();
        assert_eq!(
            index
                .insert(
                    1,
                    &[
                        record(Some(b"b"), Some(b""), 1),
                        record(None, Some(b"invalid"), 2),
                    ]
                )
                .await
                .unwrap(),
            1
        );
        assert_eq!(index.difference().await.unwrap(), (1, 1, 1, 1, 0));
    }
}
