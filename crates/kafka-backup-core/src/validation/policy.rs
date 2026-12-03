//! Effective policy resolution shared by validation checks in a run.

use std::collections::HashMap;

use serde::Serialize;
use tracing::warn;

use super::ValidationContext;
use crate::kafka::{CleanupPolicy, CleanupPolicyObservation, ConfigResourceType};

#[derive(Clone, Debug, Serialize)]
pub struct ResolvedPolicy {
    pub observed: Option<String>,
    pub assumed: bool,
    pub reason: Option<String>,
    pub effective: CleanupPolicy,
    pub provenance: &'static str,
    pub observed_at: Option<i64>,
}

impl ResolvedPolicy {
    pub(super) fn resolve(
        topic: &str,
        role: &str,
        value: Option<&str>,
        error: Option<String>,
    ) -> Self {
        match value
            .filter(|_| error.is_none())
            .map(str::parse::<CleanupPolicy>)
        {
            Some(Ok(effective)) => Self {
                observed: value.map(str::to_owned),
                assumed: false,
                reason: None,
                effective,
                provenance: "legacy_manifest_override",
                observed_at: None,
            },
            parsed => {
                let reason = error.unwrap_or_else(|| match parsed {
                    Some(Err(error)) => error.to_string(),
                    _ => "no usable cleanup.policy metadata".into(),
                });
                warn!(
                    topic, role, %reason,
                    "cleanup.policy is unknown; defaulting to delete for validation"
                );
                Self {
                    observed: value.map(str::to_owned),
                    assumed: true,
                    reason: Some(reason),
                    effective: CleanupPolicy::Delete,
                    provenance: "unknown",
                    observed_at: None,
                }
            }
        }
    }

    fn from_observation(
        topic: &str,
        role: &str,
        observation: &CleanupPolicyObservation,
        provenance: &'static str,
    ) -> Self {
        let mut policy = Self::resolve(
            topic,
            role,
            observation.value.as_deref(),
            observation.error.clone(),
        );
        policy.provenance = provenance;
        policy.observed_at = Some(observation.observed_at);
        policy
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct TopicPolicy {
    pub archive: ResolvedPolicy,
    pub target: ResolvedPolicy,
    pub archive_policy_changed: bool,
}

impl TopicPolicy {
    pub fn compacted(&self) -> bool {
        self.archive.effective.is_compacted()
            || self.target.effective.is_compacted()
            || self.archive_policy_changed
    }

    pub fn drifted(&self) -> bool {
        self.archive_policy_changed || self.archive.effective != self.target.effective
    }
}

pub type TopicPolicies = HashMap<String, TopicPolicy>;

pub async fn resolve(ctx: &ValidationContext) -> TopicPolicies {
    let resources: Vec<_> = ctx
        .backup_manifest
        .topics
        .iter()
        .map(|t| (ConfigResourceType::Topic, t.name.clone()))
        .collect();
    let described = ctx
        .target_client
        .describe_configs_per_resource(&resources)
        .await;
    let observed_at = chrono::Utc::now().timestamp_millis();
    ctx.backup_manifest
        .topics
        .iter()
        .map(|topic| {
            let archive = match &topic.cleanup_policy {
                Some(p) => ResolvedPolicy::from_observation(
                    &topic.name,
                    "archive",
                    p,
                    "backup_observation",
                ),
                None => ResolvedPolicy::resolve(
                    &topic.name,
                    "archive",
                    topic
                        .configurations
                        .get("cleanup.policy")
                        .map(String::as_str),
                    None,
                ),
            };
            let archive_policy_changed = topic
                .cleanup_policy
                .as_ref()
                .and_then(|p| p.previous.as_ref())
                .and_then(|p| p.policy())
                .is_some_and(|p| !archive.assumed && p != archive.effective);
            let observation = match &described {
                Ok(results) => {
                    match results.get(&(ConfigResourceType::Topic, topic.name.clone())) {
                        Some(Ok(entries)) => {
                            CleanupPolicyObservation::from_entries(entries, observed_at)
                        }
                        Some(Err(error)) => {
                            CleanupPolicyObservation::unknown(observed_at, error.to_string())
                        }
                        None => CleanupPolicyObservation::unknown(
                            observed_at,
                            "DescribeConfigs returned no topic result",
                        ),
                    }
                }
                Err(error) => CleanupPolicyObservation::unknown(observed_at, error.to_string()),
            };
            (
                topic.name.clone(),
                TopicPolicy {
                    archive,
                    target: ResolvedPolicy::from_observation(
                        &topic.name,
                        "target",
                        &observation,
                        "describe_configs",
                    ),
                    archive_policy_changed,
                },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    struct LogWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogWriter {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn unknown_defaults_to_delete_without_replacing_known_compaction() {
        let output = Arc::new(Mutex::new(Vec::new()));
        let log = output.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || LogWriter(log.clone()))
            .finish();
        let policies = tracing::subscriber::with_default(subscriber, || TopicPolicy {
            archive: ResolvedPolicy::resolve("orders", "archive", Some("compact"), None),
            target: ResolvedPolicy::resolve("orders", "target", None, Some("unauthorized".into())),
            archive_policy_changed: false,
        });
        assert!(policies.compacted());
        assert!(policies.drifted());
        assert!(policies.target.assumed);
        assert_eq!(policies.target.effective, CleanupPolicy::Delete);
        assert_eq!(policies.target.reason.as_deref(), Some("unauthorized"));
        assert!(policies.target.observed.is_none());
        let output = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert_eq!(
            output
                .matches("cleanup.policy is unknown; defaulting to delete for validation")
                .count(),
            1
        );
        assert!(output.contains("WARN"));
        assert!(output.contains("orders"));
        assert!(output.contains("unauthorized"));
    }
}
