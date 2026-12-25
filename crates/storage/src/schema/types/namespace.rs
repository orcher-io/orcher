//! Namespace storage types.

use orcher_common::{
    types::time::Timestamptz,
    validation::{Validatable, ValidationResult},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "postgres", derive(sqlx::FromRow))]
pub struct Namespace {
    pub id: Uuid,
    /// Unique within organization
    pub name: String,
    pub description: String,
    /// "active", "deprecated", or "deleted"
    pub status: String,
    pub owner_email: Option<String>,
    /// Days to retain ended runs, stored for every namespace: 7 where none
    /// was given. Applied only when `retention_applies`; see
    /// [`retention_days`](Self::retention_days).
    pub retention_period_days: i32,
    /// Whether `retention_period_days` was set and applies (V120). Every
    /// namespace carried a period that retention never read, so only one set
    /// since applies; for the others the engine's own period does.
    #[cfg_attr(feature = "postgres", sqlx(default))]
    pub retention_applies: bool,
    pub data: serde_json::Value,
    /// NULL for system namespaces
    pub organization_id: Option<Uuid>,
    pub created_at: Timestamptz,
    pub updated_at: Timestamptz,
    pub deleted_at: Option<Timestamptz>,
}

impl Namespace {
    /// The stored period of a namespace given none, as V019's default.
    pub const UNSET_RETENTION_DAYS: i32 = 7;

    /// The longest period a namespace may keep ended runs, in days: about a
    /// hundred years. Postgres can't subtract much more than two million
    /// days from now, and the retention cleanup does that for every
    /// namespace at once, so the API refuses more and the cleanup reads no
    /// more than this whatever is stored.
    pub const MAX_RETENTION_DAYS: i32 = 36_500;

    /// A namespace keeping ended runs `retention_period_days` days, or for
    /// the engine's own period when it is 0.
    pub fn new(name: String, retention_period_days: i32) -> Self {
        let now = Timestamptz::now();
        let retention_applies = retention_period_days > 0;
        let retention_period_days = if retention_applies {
            retention_period_days
        } else {
            Self::UNSET_RETENTION_DAYS
        };
        Self {
            id: orcher_common::types::identifiers::new_record_id(),
            name,
            description: String::new(),
            status: "active".to_string(),
            owner_email: None,
            retention_period_days,
            retention_applies,
            data: serde_json::json!({}),
            organization_id: None,
            created_at: now,
            updated_at: now,
            deleted_at: None,
        }
    }

    /// The days this namespace keeps ended runs, when it sets its own;
    /// `None` when the engine's own period applies.
    pub fn retention_days(&self) -> Option<i32> {
        self.retention_applies.then_some(self.retention_period_days)
    }

    /// Keep ended runs `days` days from now on.
    pub fn set_retention_days(&mut self, days: i32) {
        self.retention_period_days = days;
        self.retention_applies = true;
    }

    /// Follow the engine's own retention period from now on. The stored
    /// period is kept, only no longer applied.
    pub fn follow_engine_retention(&mut self) {
        self.retention_applies = false;
    }

    pub fn is_active(&self) -> bool {
        self.status == "active" && self.deleted_at.is_none()
    }

    pub fn is_deprecated(&self) -> bool {
        self.status == "deprecated"
    }

    pub fn is_deleted(&self) -> bool {
        self.deleted_at.is_some() || self.status == "deleted"
    }

    pub fn deprecate(&mut self) {
        self.status = "deprecated".to_string();
        self.updated_at = Timestamptz::now();
    }

    pub fn soft_delete(&mut self) {
        self.status = "deleted".to_string();
        self.deleted_at = Some(Timestamptz::now());
        self.updated_at = Timestamptz::now();
    }
}

impl Validatable for Namespace {
    fn validate(&self) -> ValidationResult {
        let mut result = ValidationResult::new();

        // Validate name
        if self.name.is_empty() {
            result.add_error("name", "Namespace name cannot be empty");
        }
        if self.name.len() > 100 {
            result.add_error("name", "Namespace name cannot exceed 100 characters");
        }
        if !self
            .name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            result.add_error(
                "name",
                "Namespace name can only contain alphanumeric characters, hyphens, and underscores",
            );
        }

        // Validate retention period
        if self.retention_period_days <= 0 {
            result.add_error("retention_period_days", "Retention period must be positive");
        }

        // Validate status
        if !matches!(self.status.as_str(), "active" | "deprecated" | "deleted") {
            result.add_error(
                "status",
                "Status must be 'active', 'deprecated', or 'deleted'",
            );
        }

        result
    }
}
