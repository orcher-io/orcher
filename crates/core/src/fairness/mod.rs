//! Fairness between the keys competing for the same workers (#12).
//!
//! A run may name a fairness key and a weight when it is started; its tasks
//! and children take them unless they set their own. Without one the key is
//! the run's organization, and the weight 1. Every path that hands work to a
//! worker asks one [`gate`] whether the key is within the in-flight cap and
//! handout rate its namespace sets, scaled by the weight; see that module.

pub mod gate;
pub mod limits;
pub mod refresh;

pub use gate::{FairnessCaps, FairnessGate};
pub use limits::RateLimitGate;

#[cfg(test)]
use uuid::Uuid;

/// The longest fairness key kept, in bytes.
pub const MAX_KEY_BYTES: usize = 255;

/// The highest weight a key may have.
pub const MAX_WEIGHT: f32 = 1000.0;

/// A fairness key and weight as a row stores them: `None` for the default
/// (the organization; 1).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StoredFairness {
    /// The key; `None` for the organization.
    pub key: Option<String>,
    /// The weight; `None` for 1.
    pub weight: Option<f32>,
}

impl StoredFairness {
    /// A request's key and weight, checked: empty and 0 are the defaults; a
    /// key past [`MAX_KEY_BYTES`], or a weight that is negative, not a
    /// number or past [`MAX_WEIGHT`], is refused with why.
    pub fn of_request(key: &str, weight: f32) -> Result<Self, String> {
        if key.len() > MAX_KEY_BYTES {
            return Err(format!(
                "fairness_key is {} bytes long; at most {MAX_KEY_BYTES} are kept",
                key.len()
            ));
        }
        if !(0.0..=MAX_WEIGHT).contains(&weight) {
            return Err(format!(
                "fairness_weight {weight} is outside 0 to {MAX_WEIGHT}; 0 is the default, 1"
            ));
        }
        Ok(Self {
            key: (!key.is_empty()).then(|| key.to_string()),
            weight: (weight > 0.0).then_some(weight),
        })
    }

    /// `self`, with what it leaves unset taken from `parent`: a child's
    /// start, or anything else a run schedules.
    pub fn or(self, parent: &StoredFairness) -> StoredFairness {
        StoredFairness {
            key: self.key.or_else(|| parent.key.clone()),
            weight: self.weight.or(parent.weight),
        }
    }
}

/// The key work is counted under: its own, else its organization's (the
/// empty key for none). Every reader resolves it this way, as the SQL does
/// with `COALESCE(fairness_key, organization_id::text, '')`.
pub use orcher_storage::repositories::handout_gate::effective_key;

/// A stored weight, or 1.
pub fn effective_weight(weight: Option<f32>) -> f32 {
    weight.filter(|w| *w > 0.0).unwrap_or(1.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_and_zero_are_the_defaults_and_out_of_range_is_refused() {
        assert_eq!(
            StoredFairness::of_request("", 0.0).unwrap(),
            StoredFairness::default()
        );
        assert_eq!(
            StoredFairness::of_request("tenant-a", 2.5).unwrap(),
            StoredFairness {
                key: Some("tenant-a".into()),
                weight: Some(2.5)
            }
        );
        assert!(StoredFairness::of_request(&"k".repeat(MAX_KEY_BYTES + 1), 1.0).is_err());
        assert!(StoredFairness::of_request("k", -1.0).is_err());
        assert!(StoredFairness::of_request("k", f32::NAN).is_err());
        assert!(StoredFairness::of_request("k", MAX_WEIGHT + 1.0).is_err());
    }

    #[test]
    fn a_child_takes_what_it_leaves_unset_from_its_parent() {
        let parent = StoredFairness {
            key: Some("p".into()),
            weight: Some(3.0),
        };
        let child = StoredFairness {
            key: None,
            weight: Some(0.5),
        };
        assert_eq!(
            child.or(&parent),
            StoredFairness {
                key: Some("p".into()),
                weight: Some(0.5)
            }
        );
    }

    #[test]
    fn the_default_key_is_the_organization() {
        let org = Uuid::new_v4();
        assert_eq!(effective_key(None, Some(org)), org.to_string());
        assert_eq!(effective_key(None, None), "");
        assert_eq!(effective_key(Some("k"), Some(org)), "k");
        assert_eq!(effective_weight(None), 1.0);
    }
}
