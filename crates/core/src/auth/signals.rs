//! Telling open sessions to check their credential again now.
//!
//! A worker session checks its credential again every so often while it is
//! open. When this engine hears that a credential was revoked, the sessions
//! opened with it are told at once, once what this engine remembered of it is
//! forgotten, so their check asks afresh. When revocations may have been
//! missed, every session is told, and each checks within a few seconds.

use std::collections::HashMap;
use std::sync::Mutex;
use tokio::sync::watch;

/// Where sessions hear that their credential should be checked again.
#[derive(Debug)]
pub struct CredentialSignals {
    /// By subject: moved on each time that subject's credential is revoked.
    subjects: Mutex<HashMap<String, watch::Sender<u64>>>,
    /// Moved on each time revocations may have been missed.
    everyone: watch::Sender<u64>,
}

impl Default for CredentialSignals {
    fn default() -> Self {
        Self {
            subjects: Mutex::new(HashMap::new()),
            everyone: watch::channel(0).0,
        }
    }
}

/// What one session hears: its own subject's signal, and everyone's.
#[derive(Debug)]
pub struct CredentialSignal {
    /// Its subject's credential was revoked.
    pub revoked: watch::Receiver<u64>,
    /// Revocations may have been missed.
    pub everyone: watch::Receiver<u64>,
}

impl CredentialSignals {
    /// Listen for `subject`'s signals, and everyone's.
    pub fn listen(&self, subject: &str) -> CredentialSignal {
        let mut subjects = self
            .subjects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Subjects no session listens for any more are forgotten.
        subjects.retain(|_, sender| sender.receiver_count() > 0);
        let revoked = subjects
            .entry(subject.to_string())
            .or_insert_with(|| watch::channel(0).0)
            .subscribe();
        CredentialSignal {
            revoked,
            everyone: self.everyone.subscribe(),
        }
    }

    /// `subject`'s credential was revoked: tell its sessions.
    pub fn revoked(&self, subject: &str) {
        let subjects = self
            .subjects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(sender) = subjects.get(subject) {
            sender.send_modify(|n| *n = n.wrapping_add(1));
        }
    }

    /// Revocations may have been missed: tell every session.
    pub fn everyone(&self) {
        self.everyone.send_modify(|n| *n = n.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_revocation_reaches_only_its_subjects_sessions() {
        let signals = CredentialSignals::default();
        let mut a = signals.listen("key_a");
        let mut a2 = signals.listen("key_a");
        let mut b = signals.listen("key_b");
        signals.revoked("key_a");
        assert!(a.revoked.has_changed().unwrap());
        assert!(a2.revoked.has_changed().unwrap());
        assert!(!b.revoked.has_changed().unwrap());
        a.revoked.mark_unchanged();
        signals.everyone();
        for s in [&mut a, &mut a2, &mut b] {
            assert!(s.everyone.has_changed().unwrap());
        }
        // A subject nobody listens for is forgotten.
        drop((a, a2));
        let _c = signals.listen("key_c");
        assert_eq!(signals.subjects.lock().unwrap().len(), 2);
    }
}
