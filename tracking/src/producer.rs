use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::config::Config;
use crate::events::TrackingEvent;
use crate::nats::NatsProducer;

/// Producer is the transport-agnostic tracking-event publisher. NATS is the
/// default; the Kafka variant is only present when compiled with
/// `--features kafka` and selected at runtime by EVENTBUS_PROVIDER=kafka.
/// The NATS variant is boxed because it is several times the size of the Kafka
/// one, and an enum is as large as its largest variant: every Producer moved
/// around on the kafka build would otherwise carry that footprint.
#[derive(Clone)]
pub enum Producer {
    Nats(Box<NatsProducer>),
    #[cfg(feature = "kafka")]
    Kafka(crate::kafka::KafkaProducer),
}

impl Producer {
    /// Build the active producer from config. EVENTBUS_PROVIDER selects the
    /// backend; anything other than "kafka" (the default) uses NATS. Selecting
    /// "kafka" without the `kafka` build feature is a hard error, mirroring the
    /// Go eventbus factory.
    pub async fn from_config(
        config: &Config,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        if config.eventbus_provider == "kafka" {
            #[cfg(feature = "kafka")]
            {
                return Ok(Producer::Kafka(
                    crate::kafka::KafkaProducer::new(config).await?,
                ));
            }
            #[cfg(not(feature = "kafka"))]
            {
                return Err("EVENTBUS_PROVIDER=kafka but the tracking service was built without the `kafka` feature; rebuild with --features kafka or use NATS".into());
            }
        }
        Ok(Producer::Nats(Box::new(NatsProducer::new(config).await?)))
    }

    pub async fn publish(&self, event: TrackingEvent) {
        match self {
            Producer::Nats(p) => p.publish(event).await,
            #[cfg(feature = "kafka")]
            Producer::Kafka(p) => p.publish(event).await,
        }
    }
}

/// How many times one event is offered to the bus and how long to wait between offers. Every offer carries
/// the same event, so the same `event_id`: the broker's duplicate window and the consumer's key make a
/// publish that landed after its ack was lost a no-op.
#[derive(Clone, Copy)]
pub struct RetryPolicy {
    pub attempts: u32,
    pub base: Duration,
    pub max: Duration,
}

/// About three seconds in all: long enough for a broker restart or a leader election, short enough that a
/// spawned publish never piles up behind a bus that is down for good.
pub const PUBLISH_RETRY: RetryPolicy = RetryPolicy {
    attempts: 4,
    base: Duration::from_millis(200),
    max: Duration::from_secs(2),
};

static EVENTS_DROPPED: AtomicU64 = AtomicU64::new(0);

/// Events given up on since the process started, each of which was also reported with its event id.
#[allow(dead_code)]
pub fn events_dropped() -> u64 {
    EVENTS_DROPPED.load(Ordering::Relaxed)
}

/// Runs `attempt` until it succeeds or the policy is spent. Ok carries the attempts used; Err the last error.
pub async fn retry_publish<F, Fut>(policy: RetryPolicy, mut attempt: F) -> Result<u32, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let mut delay = policy.base;
    let mut last = String::new();
    for n in 1..=policy.attempts.max(1) {
        match attempt().await {
            Ok(()) => return Ok(n),
            Err(e) => last = e,
        }
        if n < policy.attempts {
            tokio::time::sleep(delay).await;
            delay = (delay * 4).min(policy.max);
        }
    }
    EVENTS_DROPPED.fetch_add(1, Ordering::Relaxed);
    Err(last)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    const FAST: RetryPolicy = RetryPolicy {
        attempts: 4,
        base: Duration::from_millis(1),
        max: Duration::from_millis(4),
    };

    /// A bus that is down for the first calls and then back: the event lands, and it is the same event each time.
    #[tokio::test]
    async fn an_outage_that_ends_inside_the_policy_delivers_the_same_event() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let outage = 2;
        let s = seen.clone();
        let used = retry_publish(FAST, move || {
            let s = s.clone();
            async move {
                let mut s = s.lock().unwrap();
                s.push("evt-1".to_string());
                if s.len() <= outage {
                    Err("no responders".to_string())
                } else {
                    Ok(())
                }
            }
        })
        .await;
        assert_eq!(used, Ok(3));
        assert!(seen.lock().unwrap().iter().all(|id| id == "evt-1"));
    }

    #[tokio::test]
    async fn a_success_is_not_repeated() {
        let calls = Arc::new(Mutex::new(0));
        let c = calls.clone();
        let used = retry_publish(FAST, move || {
            let c = c.clone();
            async move {
                *c.lock().unwrap() += 1;
                Ok(())
            }
        })
        .await;
        assert_eq!(used, Ok(1));
        assert_eq!(*calls.lock().unwrap(), 1);
    }

    /// Exhaustion is an error the caller reports with the event id, and is counted: never a silent drop.
    #[tokio::test]
    async fn exhaustion_returns_the_last_error_and_is_counted() {
        let before = events_dropped();
        let calls = Arc::new(Mutex::new(0u32));
        let c = calls.clone();
        let out = retry_publish(FAST, move || {
            let c = c.clone();
            async move {
                let mut c = c.lock().unwrap();
                *c += 1;
                Err(format!("down {}", *c))
            }
        })
        .await;
        assert_eq!(out, Err("down 4".to_string()));
        assert_eq!(*calls.lock().unwrap(), FAST.attempts);
        assert!(events_dropped() > before);
    }

    #[tokio::test]
    async fn the_wait_between_offers_is_bounded() {
        let start = std::time::Instant::now();
        let _ = retry_publish(
            RetryPolicy {
                attempts: 5,
                base: Duration::from_millis(5),
                max: Duration::from_millis(10),
            },
            || async { Err::<(), _>("down".to_string()) },
        )
        .await;
        // 5 + 10 + 10 + 10 = 35ms of waiting; a runaway backoff would be far past this.
        assert!(start.elapsed() < Duration::from_millis(500));
    }
}
