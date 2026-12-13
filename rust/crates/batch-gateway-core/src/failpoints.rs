//! Instance-scoped, one-shot async fault gates, available only with `failpoints`.
//! Tests arm a named boundary before starting work, wait for it to be reached,
//! then resume, inject an error, or abort the paused task without cleanup.
//! Dropping the controller releases its gate; no executor thread is blocked.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;

/// A failure injected at a named boundary.
#[derive(Debug, thiserror::Error)]
#[error("injected failure at {0}")]
pub struct Fault(&'static str);

#[derive(Debug)]
struct Gate {
    taken: AtomicBool,
    reached: watch::Sender<bool>,
    decision: watch::Receiver<Option<bool>>,
}

/// Gates shared only by clones of this value, never by unrelated instances.
#[derive(Clone, Debug, Default)]
pub struct Failpoints {
    gates: BTreeMap<&'static str, Arc<Gate>>,
}

/// Controls a single armed hit. Dropping it resumes a paused operation.
#[derive(Debug)]
pub struct Pause {
    reached: watch::Receiver<bool>,
    decision: watch::Sender<Option<bool>>,
}

impl Failpoints {
    /// Arm the next hit at `name`. Replacing a gate leaves its old controller
    /// responsible for any operation already waiting on that gate.
    pub fn pause(&mut self, name: &'static str) -> Pause {
        let (reached, receiver) = watch::channel(false);
        let (decision, action) = watch::channel(None);
        self.gates.insert(
            name,
            Arc::new(Gate {
                taken: AtomicBool::new(false),
                reached,
                decision: action,
            }),
        );
        Pause {
            reached: receiver,
            decision,
        }
    }

    /// Reach a gate, once across all clones, and await its controller.
    ///
    /// # Errors
    /// Returns [`Fault`] when the controller chooses [`Pause::fail`].
    pub async fn hit(&self, name: &'static str) -> Result<(), Fault> {
        let Some(gate) = self.gates.get(name) else {
            return Ok(());
        };
        if gate.taken.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let mut decision = gate.decision.clone();
        gate.reached.send_replace(true);
        let fail = decision
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|value| *value)
            .unwrap_or(false);
        if fail { Err(Fault(name)) } else { Ok(()) }
    }
}

impl Pause {
    /// Wait until the operation reaches this boundary.
    ///
    /// # Errors
    /// Returns a channel error if every copy of the armed gate was dropped.
    /// Callers should also bound this wait with their test's timeout.
    pub async fn reached(&mut self) -> Result<(), watch::error::RecvError> {
        self.reached.wait_for(|reached| *reached).await.map(|_| ())
    }

    /// Resume normally; later hits pass through without pausing.
    pub fn resume(self) {
        self.decision.send_replace(Some(false));
    }

    /// Resume with an injected failure.
    pub fn fail(self) {
        self.decision.send_replace(Some(true));
    }
}

impl Drop for Pause {
    fn drop(&mut self) {
        // Preserve an explicit failure when fail() consumes the controller.
        self.decision.send_if_modified(|value| {
            if value.is_some() {
                return false;
            }
            *value = Some(false);
            true
        });
    }
}

#[cfg(test)]
mod tests {
    use super::Failpoints;
    use std::time::Duration;

    #[tokio::test]
    async fn gates_are_async_one_shot_and_instance_scoped() {
        let mut points = Failpoints::default();
        let mut gate = points.pause("test");
        let active = points.clone();
        let task = tokio::spawn(async move { active.hit("test").await });
        tokio::time::timeout(Duration::from_secs(1), gate.reached())
            .await
            .unwrap()
            .unwrap();
        assert!(!task.is_finished());
        Failpoints::default().hit("test").await.unwrap();
        points.hit("test").await.unwrap();
        gate.fail();
        assert!(task.await.unwrap().is_err());
        points.hit("test").await.unwrap();
    }

    #[tokio::test]
    async fn dropping_controller_releases_a_waiter() {
        let mut points = Failpoints::default();
        let mut gate = points.pause("test");
        let task = tokio::spawn(async move { points.hit("test").await });
        tokio::time::timeout(Duration::from_secs(1), gate.reached())
            .await
            .unwrap()
            .unwrap();
        drop(gate);
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
