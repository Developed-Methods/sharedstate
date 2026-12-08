//! Tracks one failure path (dialing a peer, forwarding actions to it) so a
//! fault is logged when it starts, again only after
//! `FAILURE_REMINDER_INTERVAL` while it lasts, and once when it ends. The
//! caller counts every failure in its own counters; this decides only
//! which failures are worth a log line.

use std::time::Duration;

use tokio::time::Instant;

/// How long a path may keep failing before it is logged again.
pub(crate) const FAILURE_REMINDER_INTERVAL: Duration = Duration::from_secs(600);

#[derive(Debug, Default)]
pub(crate) struct FailureEpisode {
    open: Option<OpenEpisode>,
}

#[derive(Debug)]
struct OpenEpisode {
    started: Instant,
    last_logged: Instant,
    failures: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FailureLog {
    /// The first failure since the path last worked: log it.
    Started,
    /// The path kept failing for `FAILURE_REMINDER_INTERVAL` since it was
    /// last logged: log it again with the count.
    StillFailing { failures: u64, failing_for: Duration },
    /// Count it, do not log it.
    Quiet { failures: u64 },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Recovered {
    /// Failures between the first failure and this success, inclusive.
    pub failures: u64,
    pub failing_for: Duration,
}

impl FailureEpisode {
    pub(crate) fn fail(&mut self, now: Instant) -> FailureLog {
        let Some(open) = &mut self.open else {
            self.open = Some(OpenEpisode {
                started: now,
                last_logged: now,
                failures: 1,
            });
            return FailureLog::Started;
        };

        open.failures += 1;
        if now.saturating_duration_since(open.last_logged) < FAILURE_REMINDER_INTERVAL {
            return FailureLog::Quiet {
                failures: open.failures,
            };
        }
        open.last_logged = now;
        FailureLog::StillFailing {
            failures: open.failures,
            failing_for: now.saturating_duration_since(open.started),
        }
    }

    /// Closes the episode. Returns what to log, or `None` if the path was
    /// not failing.
    pub(crate) fn succeed(&mut self, now: Instant) -> Option<Recovered> {
        let open = self.open.take()?;
        Some(Recovered {
            failures: open.failures,
            failing_for: now.saturating_duration_since(open.started),
        })
    }

    pub(crate) fn is_failing(&self) -> bool {
        self.open.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn episode_logs_first_failure_then_reminders_then_one_recovery() {
        let start = Instant::now();
        let mut episode = FailureEpisode::default();

        assert_eq!(episode.succeed(start), None, "a healthy path has nothing to report");
        assert_eq!(episode.fail(start), FailureLog::Started);
        for failures in 2..=100 {
            assert_eq!(episode.fail(start + Duration::from_secs(1)), FailureLog::Quiet { failures });
        }

        let reminder_at = start + FAILURE_REMINDER_INTERVAL;
        assert_eq!(
            episode.fail(reminder_at),
            FailureLog::StillFailing {
                failures: 101,
                failing_for: FAILURE_REMINDER_INTERVAL
            }
        );
        assert_eq!(episode.fail(reminder_at + Duration::from_secs(1)), FailureLog::Quiet { failures: 102 });

        let recovered_at = reminder_at + Duration::from_secs(5);
        assert_eq!(
            episode.succeed(recovered_at),
            Some(Recovered {
                failures: 102,
                failing_for: recovered_at - start
            })
        );
        assert_eq!(episode.succeed(recovered_at), None, "recovery is reported once");
        assert_eq!(episode.fail(recovered_at), FailureLog::Started, "the next failure starts a new episode");
    }
}
