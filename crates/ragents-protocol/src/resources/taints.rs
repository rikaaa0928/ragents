use super::ProtocolValidationError;
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaintEffect {
    #[default]
    NoSchedule,
    PreferNoSchedule,
    NoExecute,
}

impl TaintEffect {
    pub fn parse_str(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("no_schedule") || trimmed.eq_ignore_ascii_case("noschedule")
        {
            Some(Self::NoSchedule)
        } else if trimmed.eq_ignore_ascii_case("prefer_no_schedule")
            || trimmed.eq_ignore_ascii_case("prefernoschedule")
        {
            Some(Self::PreferNoSchedule)
        } else if trimmed.eq_ignore_ascii_case("no_execute")
            || trimmed.eq_ignore_ascii_case("noexecute")
        {
            Some(Self::NoExecute)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoSchedule => "no_schedule",
            Self::PreferNoSchedule => "prefer_no_schedule",
            Self::NoExecute => "no_execute",
        }
    }
}

impl fmt::Display for TaintEffect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Taint {
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default)]
    pub effect: TaintEffect,
}

impl Taint {
    pub fn new(key: impl Into<String>, value: Option<String>, effect: TaintEffect) -> Self {
        Self {
            key: key.into(),
            value,
            effect,
        }
    }

    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        let k = self.key.trim();
        if k.is_empty() {
            return Err(ProtocolValidationError::InvalidTaint(
                "taint key must not be empty".to_string(),
            ));
        }
        if k.contains(':') || k.contains('=') || k.chars().any(|c| c.is_whitespace()) {
            return Err(ProtocolValidationError::InvalidTaint(format!(
                "taint key '{}' must not contain ':', '=' or whitespace",
                self.key
            )));
        }
        Ok(())
    }
}

impl fmt::Display for Taint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.value.as_deref() {
            Some(v) if !v.is_empty() => write!(f, "{}={}:{}", self.key, v, self.effect),
            _ => write!(f, "{}:{}", self.key, self.effect),
        }
    }
}

pub fn parse_taint_str(raw: &str) -> Result<Taint, ProtocolValidationError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProtocolValidationError::InvalidTaint(
            "taint specification cannot be empty".to_string(),
        ));
    }
    let (lhs, effect) = match trimmed.rsplit_once(':') {
        Some((before, eff_str)) => {
            let eff = TaintEffect::parse_str(eff_str).ok_or_else(|| {
                ProtocolValidationError::InvalidTaint(format!(
                    "unknown taint effect '{eff_str}' (expected no_schedule, prefer_no_schedule, or no_execute)"
                ))
            })?;
            (before, eff)
        }
        None => (trimmed, TaintEffect::NoSchedule),
    };
    let (key, value) = match lhs.split_once('=') {
        Some((k, v)) => (
            k.trim().to_string(),
            if v.trim().is_empty() {
                None
            } else {
                Some(v.trim().to_string())
            },
        ),
        None => (lhs.trim().to_string(), None),
    };
    let taint = Taint { key, value, effect };
    taint.validate()?;
    Ok(taint)
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TolerationOperator {
    #[default]
    Equal,
    Exists,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Toleration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default)]
    pub operator: TolerationOperator,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<TaintEffect>,
}

impl Toleration {
    pub fn exists_all() -> Self {
        Self {
            key: None,
            operator: TolerationOperator::Exists,
            value: None,
            effect: None,
        }
    }

    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        match self.operator {
            TolerationOperator::Equal => {
                if self.key.as_deref().is_none_or(|k| k.trim().is_empty()) {
                    return Err(ProtocolValidationError::InvalidToleration(
                        "toleration with operator 'equal' requires a non-empty key".to_string(),
                    ));
                }
            }
            TolerationOperator::Exists => {
                if self.value.as_deref().is_some_and(|v| !v.is_empty()) {
                    return Err(ProtocolValidationError::InvalidToleration(
                        "toleration with operator 'exists' must not specify a value".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn matches(&self, taint: &Taint) -> bool {
        if let Some(expected_effect) = self.effect {
            if expected_effect != taint.effect {
                return false;
            }
        }
        match self.operator {
            TolerationOperator::Exists => match self.key.as_deref() {
                None => true,
                Some(k) if k.trim().is_empty() => true,
                Some(k) => k == taint.key,
            },
            TolerationOperator::Equal => {
                self.key.as_deref() == Some(taint.key.as_str())
                    && self.value.as_deref().unwrap_or("") == taint.value.as_deref().unwrap_or("")
            }
        }
    }
}

impl fmt::Display for Toleration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.operator {
            TolerationOperator::Exists => match self.key.as_deref().filter(|k| !k.is_empty()) {
                Some(k) => write!(f, "{k}:exists")?,
                None => write!(f, "*")?,
            },
            TolerationOperator::Equal => {
                let k = self.key.as_deref().unwrap_or("");
                match self.value.as_deref() {
                    Some(v) if !v.is_empty() => write!(f, "{k}={v}")?,
                    _ => write!(f, "{k}")?,
                }
            }
        }
        if let Some(eff) = self.effect {
            write!(f, ":{eff}")?;
        }
        Ok(())
    }
}

pub fn parse_toleration_str(raw: &str) -> Result<Toleration, ProtocolValidationError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProtocolValidationError::InvalidToleration(
            "toleration specification cannot be empty".to_string(),
        ));
    }
    let (lhs, effect) = if let Some((before, eff_str)) = trimmed.rsplit_once(':') {
        if let Some(eff) = TaintEffect::parse_str(eff_str) {
            (before.trim(), Some(eff))
        } else {
            (trimmed, None)
        }
    } else {
        (trimmed, None)
    };

    let tol = if lhs == "*" {
        Toleration {
            key: None,
            operator: TolerationOperator::Exists,
            value: None,
            effect,
        }
    } else if let Some((before_op, op_str)) = lhs.rsplit_once(':') {
        if op_str.trim().eq_ignore_ascii_case("exists") {
            let k = before_op.trim();
            if k.is_empty() || k == "*" {
                Toleration {
                    key: None,
                    operator: TolerationOperator::Exists,
                    value: None,
                    effect,
                }
            } else {
                Toleration {
                    key: Some(k.to_string()),
                    operator: TolerationOperator::Exists,
                    value: None,
                    effect,
                }
            }
        } else {
            return Err(ProtocolValidationError::InvalidToleration(format!(
                "invalid toleration segment '{op_str}' in '{raw}'"
            )));
        }
    } else if let Some((k, v)) = lhs.split_once('=') {
        Toleration {
            key: Some(k.trim().to_string()),
            operator: TolerationOperator::Equal,
            value: if v.trim().is_empty() {
                None
            } else {
                Some(v.trim().to_string())
            },
            effect,
        }
    } else {
        Toleration {
            key: Some(lhs.to_string()),
            operator: TolerationOperator::Equal,
            value: None,
            effect,
        }
    };
    tol.validate()?;
    Ok(tol)
}

pub fn untolerated_taints<'a>(taints: &'a [Taint], tolerations: &[Toleration]) -> Vec<&'a Taint> {
    taints
        .iter()
        .filter(|taint| !tolerations.iter().any(|tol| tol.matches(taint)))
        .collect()
}

pub fn tolerates_all_blocking_taints(taints: &[Taint], tolerations: &[Toleration]) -> bool {
    !untolerated_taints(taints, tolerations)
        .into_iter()
        .any(|t| matches!(t.effect, TaintEffect::NoSchedule | TaintEffect::NoExecute))
}

pub fn tolerates_no_execute_taints(taints: &[Taint], tolerations: &[Toleration]) -> bool {
    !untolerated_taints(taints, tolerations)
        .into_iter()
        .any(|t| t.effect == TaintEffect::NoExecute)
}

pub fn untolerated_prefer_no_schedule_count(taints: &[Taint], tolerations: &[Toleration]) -> usize {
    untolerated_taints(taints, tolerations)
        .into_iter()
        .filter(|t| t.effect == TaintEffect::PreferNoSchedule)
        .count()
}
