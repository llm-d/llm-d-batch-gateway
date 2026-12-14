//! Go AIMD: a success window equals the current limit; any overload resets
//! the window and floors limit * factor. A permit spans all HTTP retries.
use super::AimdConfig;
use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Debug)]
struct State {
    active: usize,
    limit: usize,
    successes: usize,
}
#[derive(Debug)]
pub(crate) struct Limit {
    state: Mutex<State>,
    changed: Notify,
    maximum: usize,
    aimd: Option<AimdConfig>,
}
impl Limit {
    pub(super) fn new(maximum: usize, aimd: Option<AimdConfig>) -> Self {
        Self {
            state: Mutex::new(State {
                active: 0,
                limit: maximum,
                successes: 0,
            }),
            changed: Notify::new(),
            maximum,
            aimd,
        }
    }
    pub(super) fn current(&self) -> usize {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).limit
    }
    pub(super) async fn acquire(&self) -> Permit<'_> {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.active < state.limit {
                    state.active += 1;
                    return Permit(self);
                }
            }
            notified.await;
        }
    }
    /// None means no HTTP response (network/timeout/parse/TTL-expired error):
    /// Go's recordAIMDSignal leaves the controller unchanged in that case.
    pub(super) fn signal(&self, capacity: Option<bool>) {
        let Some(aimd) = &self.aimd else { return };
        let Some(capacity) = capacity else { return };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if capacity {
            state.limit = aimd
                .min
                .max((state.limit as f64 * aimd.backoff_factor).floor() as usize);
            state.successes = 0;
        } else {
            state.successes += 1;
            if state.successes >= state.limit {
                state.limit = self
                    .maximum
                    .min(state.limit.saturating_add(aimd.additive_increase));
                state.successes = 0;
            }
        }
        drop(state);
        self.changed.notify_waiters();
    }
}
pub(super) struct Permit<'a>(&'a Limit);
impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        state.active = state.active.saturating_sub(1);
        drop(state);
        self.0.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn go_aimd_vectors() {
        let limit = Limit::new(10, Some(AimdConfig::default()));
        let vectors: serde_json::Value =
            serde_json::from_str(include_str!("../../testdata/direct-dispatch.json")).unwrap();
        for step in vectors["aimd"].as_array().unwrap() {
            limit.signal(step["capacity"].as_bool());
            assert_eq!(limit.current() as u64, step["limit"].as_u64().unwrap());
        }
    }
    #[tokio::test]
    async fn shrinking_waits_for_existing_requests_and_cancel_releases_permits() {
        let limit = Limit::new(
            2,
            Some(AimdConfig {
                min: 1,
                ..Default::default()
            }),
        );
        let a = limit.acquire().await;
        let b = limit.acquire().await;
        limit.signal(Some(true));
        drop(a);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), limit.acquire())
                .await
                .is_err()
        );
        drop(b);
        let _next = tokio::time::timeout(std::time::Duration::from_secs(1), limit.acquire())
            .await
            .unwrap();
    }
}
