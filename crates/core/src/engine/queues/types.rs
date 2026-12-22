//! Queue entry types.

#![allow(missing_docs)]

// Re-export all coordination types from storage
pub use orcher_storage::schema::types::coordination::{
    DeadLetterTask, OutboxTask, OutboxTaskType, QueueMetrics, TaskStatus, TimerTask, TimerTaskType,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_types_are_exported() {
        // Compile-time test to ensure all types are properly re-exported
        fn _assert_types_available() {
            let _: OutboxTask;
            let _: TimerTask;
            let _: DeadLetterTask;
            let _: TaskStatus;
            let _: OutboxTaskType;
            let _: TimerTaskType;
            let _: QueueMetrics;
        }
    }
}
