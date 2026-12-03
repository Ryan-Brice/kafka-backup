//! Effective topic cleanup policy, separate from restore configuration overrides.

use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

use super::ConfigEntry;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CleanupPolicy {
    #[serde(rename = "delete")]
    Delete,
    #[serde(rename = "compact")]
    Compact,
    #[serde(rename = "compact,delete")]
    CompactDelete,
}

impl CleanupPolicy {
    pub fn parse(value: &str) -> Result<Self, String> {
        let mut compact = false;
        let mut delete = false;
        for token in value.split(',').map(str::trim) {
            match token {
                "compact" => compact = true,
                "delete" => delete = true,
                _ => return Err(format!("Invalid cleanup.policy token {token:?}")),
            }
        }
        match (compact, delete) {
            (true, true) => Ok(Self::CompactDelete),
            (true, false) => Ok(Self::Compact),
            (false, true) => Ok(Self::Delete),
            (false, false) => Err("Empty cleanup.policy".to_string()),
        }
    }

    pub fn is_compacted(self) -> bool {
        matches!(self, Self::Compact | Self::CompactDelete)
    }

    pub fn has_delete(self) -> bool {
        matches!(self, Self::Delete | Self::CompactDelete)
    }
}

impl FromStr for CleanupPolicy {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl fmt::Display for CleanupPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Delete => "delete",
            Self::Compact => "compact",
            Self::CompactDelete => "compact,delete",
        })
    }
}

/// A point-in-time broker observation, not proof of policy for older segments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupPolicyObservation {
    pub value: Option<String>,
    /// Epoch milliseconds when discovery was attempted.
    pub observed_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_retention_ms: Option<i64>,
    /// Last usable observation, retained only as historical provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<Box<CleanupPolicyObservation>>,
}

impl CleanupPolicyObservation {
    pub fn unknown(observed_at: i64, error: impl Into<String>) -> Self {
        Self {
            value: None,
            observed_at,
            error: Some(error.into()),
            retention_ms: None,
            delete_retention_ms: None,
            previous: None,
        }
    }

    pub fn from_entries(entries: &[ConfigEntry], observed_at: i64) -> Self {
        let value = |name| {
            entries
                .iter()
                .find(|entry| entry.name == name && !entry.is_sensitive)
                .and_then(|entry| entry.value.clone())
        };
        let raw_policy = value("cleanup.policy");
        let policy = raw_policy
            .as_deref()
            .ok_or_else(|| "DescribeConfigs returned no effective cleanup.policy".to_string())
            .and_then(CleanupPolicy::parse);
        Self {
            value: raw_policy,
            observed_at,
            error: policy.err(),
            retention_ms: value("retention.ms").and_then(|value| value.parse().ok()),
            delete_retention_ms: value("delete.retention.ms").and_then(|value| value.parse().ok()),
            previous: None,
        }
    }

    pub fn policy(&self) -> Option<CleanupPolicy> {
        if self.error.is_some() {
            return None;
        }
        self.value.as_deref().and_then(|value| value.parse().ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_policy_as_a_set() {
        for value in [
            "compact,delete",
            " delete , compact ",
            "compact,delete,compact",
        ] {
            let policy: CleanupPolicy = value.parse().unwrap();
            assert_eq!(policy, CleanupPolicy::CompactDelete);
            assert!(policy.is_compacted());
            assert!(policy.has_delete());
        }
        assert!(!CleanupPolicy::Delete.is_compacted());
        assert!(!CleanupPolicy::Compact.has_delete());
        for value in ["", " ", "compact,", ",delete", "COMPACT", "compact,unknown"] {
            assert!(CleanupPolicy::parse(value).is_err(), "{value:?}");
        }
    }

    fn entry(name: &str, value: &str) -> ConfigEntry {
        ConfigEntry {
            name: name.into(),
            value: Some(value.into()),
            read_only: false,
            config_source: 5,
            is_default: true,
            is_sensitive: false,
        }
    }

    #[test]
    fn observes_inherited_policy_without_inventing_defaults() {
        let observation = CleanupPolicyObservation::from_entries(
            &[
                entry("cleanup.policy", "compact"),
                entry("retention.ms", "-1"),
                entry("delete.retention.ms", "86400000"),
            ],
            42,
        );
        assert_eq!(observation.policy(), Some(CleanupPolicy::Compact));
        assert_eq!(observation.retention_ms, Some(-1));
        assert_eq!(observation.delete_retention_ms, Some(86_400_000));
        assert_eq!(observation.observed_at, 42);
        for entries in [vec![], vec![entry("cleanup.policy", "bogus")]] {
            let unknown = CleanupPolicyObservation::from_entries(&entries, 43);
            assert_eq!(unknown.policy(), None);
            assert!(unknown.error.is_some());
        }
    }
}
