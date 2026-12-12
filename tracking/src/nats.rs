use async_nats::jetstream;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use rustls::pki_types::{pem::PemObject, CertificateDer};

use crate::config::Config;
use crate::events::TrackingEvent;
use crate::observability;
use crate::producer::{retry_publish, PUBLISH_RETRY};

/// NatsProducer publishes tracking events to NATS JetStream as JSON. The subject
/// is `<prefix>.<topic>` (e.g. `warmbly.tracking-events`), matching the Go
/// NATSBus subject mapping so the consumer's JetStream subscription captures it.
/// The JetStream stream is created by the Go consumer on startup; this service
/// only publishes.
#[derive(Clone)]
pub struct NatsProducer {
    js: jetstream::Context,
    subject: String,
}

impl NatsProducer {
    pub async fn new(config: &Config) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // async-nats ignores credentials in the URL, so lift `user:pass@` or
        // `token@` into the options the way the Go client does on its own.
        let addresses: Vec<async_nats::ServerAddr> = config
            .nats_url
            .split(',')
            .map(|address| address.trim().parse())
            .collect::<Result<_, _>>()?;
        let addr = addresses.first().ok_or("NATS_URL requires a server")?;
        let mut opts = async_nats::ConnectOptions::new();
        if let Some(user) = addr.username() {
            opts = match addr.password() {
                Some(pass) => opts.user_and_password(user.to_string(), pass.to_string()),
                None => opts.token(user.to_string()),
            };
        }
        // A managed bus authenticates with a user JWT and nkey seed, which no
        // URL can carry. NATS_CREDS_B64 is the single-line form the fleet needs
        // (docker --env-file cannot express a multi-line value); NATS_CREDS is
        // a path, for containers and local development.
        if let Ok(b64) = std::env::var("NATS_CREDS_B64") {
            if !b64.trim().is_empty() {
                let raw = BASE64.decode(b64.trim())?;
                opts = opts.credentials(std::str::from_utf8(&raw)?)?;
            }
        } else if let Ok(path) = std::env::var("NATS_CREDS") {
            if !path.trim().is_empty() {
                let contents = std::fs::read_to_string(path.trim())?;
                opts = opts.credentials(&contents)?;
            }
        }

        if let Ok(raw) = std::env::var("NATS_TLS_CA_B64") {
            if !raw.trim().is_empty() {
                let pem = BASE64.decode(raw.trim())?;
                let mut roots = rustls::RootCertStore::empty();
                for certificate in CertificateDer::pem_slice_iter(&pem) {
                    roots.add(certificate?)?;
                }
                if roots.is_empty() {
                    return Err("NATS_TLS_CA_B64 contains no certificates".into());
                }
                opts = opts.require_tls(true).tls_client_config(
                    rustls::ClientConfig::builder()
                        .with_root_certificates(roots)
                        .with_no_client_auth(),
                );
            }
        }

        let client = opts.connect(addresses).await?;
        let js = jetstream::new(client);
        let subject = format!("{}.{}", config.nats_subject_prefix, config.kafka_topic);
        tracing::info!(
            "NATS producer connected to {}, publishing to subject {}",
            redact_url(&config.nats_url),
            subject
        );
        Ok(Self { js, subject })
    }

    pub async fn publish(&self, event: TrackingEvent) {
        let payload = match serde_json::to_vec(&event) {
            Ok(p) => p,
            Err(e) => {
                observability::report_issue(
                    "Failed to serialize tracking event to JSON",
                    &e.to_string(),
                );
                return;
            }
        };

        // Every offer is the same event under the same Nats-Msg-Id, so the broker collapses an offer that landed
        // after its ack was lost. Awaiting the ack is what turns a missing stream or no responders into an error.
        let js = self.js.clone();
        let subject = self.subject.clone();
        let headers = msg_id_headers(&event);
        let result = retry_publish(PUBLISH_RETRY, || {
            let (js, subject, headers, payload) = (
                js.clone(),
                subject.clone(),
                headers.clone(),
                payload.clone(),
            );
            async move {
                match js
                    .publish_with_headers(subject, headers, payload.into())
                    .await
                {
                    Ok(ack) => ack.await.map(|_| ()).map_err(|e| e.to_string()),
                    Err(e) => Err(e.to_string()),
                }
            }
        })
        .await;

        match result {
            Ok(1) => tracing::debug!(
                "Published {} event for task {}",
                event.event_type,
                event.task_id
            ),
            Ok(n) => tracing::warn!(
                "Published {} event {} for task {} after {} attempts",
                event.event_type,
                event.event_id,
                event.task_id,
                n
            ),
            Err(e) => observability::report_issue(
                "Failed to publish tracking event to NATS after retries",
                &format!(
                    "event_id={}, event_type={}, task_id={}, attempts={}, error={}",
                    event.event_id, event.event_type, event.task_id, PUBLISH_RETRY.attempts, e
                ),
            ),
        }
    }
}

// msg_id_headers makes every publish of one event carry the same broker message id.
fn msg_id_headers(event: &TrackingEvent) -> async_nats::HeaderMap {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", event.event_id.as_str());
    headers
}

// redact_url drops any userinfo so credentials never reach the logs.
fn redact_url(raw: &str) -> String {
    match (raw.find("://"), raw.rfind('@')) {
        (Some(scheme_end), Some(at)) if at > scheme_end => {
            format!("{}://***@{}", &raw[..scheme_end], &raw[at + 1..])
        }
        _ => raw.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::{msg_id_headers, redact_url, NatsProducer};
    use crate::events::{new_event_id, TrackingEvent};
    use async_nats::jetstream;

    /// A retry publishes the same event value, so it carries the same message id; another event never does.
    #[test]
    fn the_broker_message_id_is_the_event_id() {
        let mk = |event_id: String| TrackingEvent {
            event_id,
            event_type: "EMAIL_OPENED".to_string(),
            task_id: "11111111-2222-3333-4444-555555555555".to_string(),
            original_url: None,
            link_id: None,
            timestamp: "2026-09-12T07:00:00Z".to_string(),
            user_agent: None,
            ip_hash: None,
            client_ip: None,
            scanner: None,
            scanner_probable: false,
        };
        let a = mk(new_event_id());
        let id = |e: &TrackingEvent| {
            msg_id_headers(e)
                .get("Nats-Msg-Id")
                .map(|v| v.as_str().to_string())
        };
        assert_eq!(id(&a), Some(a.event_id.clone()));
        assert_eq!(id(&a), id(&a), "a retry of one event reuses its id");
        assert_ne!(id(&a), id(&mk(new_event_id())));
    }

    #[test]
    fn redacts_userinfo_only() {
        assert_eq!(redact_url("nats://127.0.0.1:4222"), "nats://127.0.0.1:4222");
        assert_eq!(
            redact_url("tls://tok3n@nats.example.com:4222"),
            "tls://***@nats.example.com:4222"
        );
        assert_eq!(redact_url("nats://u:p@h:4222"), "nats://***@h:4222");
    }

    fn sample(event_id: String) -> TrackingEvent {
        TrackingEvent {
            event_id,
            event_type: "EMAIL_OPENED".to_string(),
            task_id: "11111111-2222-3333-4444-555555555555".to_string(),
            original_url: None,
            link_id: None,
            timestamp: "2026-09-12T07:00:00Z".to_string(),
            user_agent: None,
            ip_hash: None,
            client_ip: None,
            scanner: None,
            scanner_probable: false,
        }
    }

    /// Needs a disposable JetStream server: P61_DISPOSABLE_NATS=nats://127.0.0.1:<port>
    /// (never 4222), run with `cargo test -- --ignored`.
    #[tokio::test]
    #[ignore]
    async fn a_retried_publish_is_stored_once_on_a_real_broker() {
        let url = std::env::var("P61_DISPOSABLE_NATS").expect("P61_DISPOSABLE_NATS");
        assert!(
            url.contains("127.0.0.1") && !url.contains(":4222"),
            "not a disposable loopback broker"
        );
        let client = async_nats::connect(&url).await.expect("connect");
        let js = jetstream::new(client);
        let name = format!("P61_{}", new_event_id().replace('-', ""));
        let subject = format!("p61.{}.tracking-events", name);
        js.create_stream(jetstream::stream::Config {
            name: name.clone(),
            subjects: vec![subject.clone()],
            ..Default::default()
        })
        .await
        .expect("create stream");

        let producer = NatsProducer {
            js: js.clone(),
            subject,
        };
        let first = sample(new_event_id());
        producer.publish(first.clone()).await;
        producer.publish(first.clone()).await; // a retry of the same event
        producer.publish(sample(new_event_id())).await; // another event

        let mut stream = js.get_stream(&name).await.expect("stream");
        let stored = stream.info().await.expect("info").state.messages;
        assert_eq!(stored, 2, "one retried event and one other event");
        js.delete_stream(&name).await.expect("cleanup");
    }

    /// The bus goes down while an event is being published and comes back inside the retry window: the event
    /// is stored once. Needs P61_DISPOSABLE_NATS as above plus P61_NATS_CONTAINER, the disposable container's
    /// name, which this test stops and starts; run with `cargo test -- --ignored`.
    #[tokio::test]
    #[ignore]
    async fn an_event_published_during_an_outage_lands_once_after_recovery() {
        let url = std::env::var("P61_DISPOSABLE_NATS").expect("P61_DISPOSABLE_NATS");
        let container = std::env::var("P61_NATS_CONTAINER").expect("P61_NATS_CONTAINER");
        assert!(
            url.contains("127.0.0.1") && !url.contains(":4222") && container.starts_with("p61-"),
            "not a disposable broker"
        );
        let docker = |verb: &str| {
            assert!(std::process::Command::new("docker")
                .args([verb, &container])
                .output()
                .expect("docker")
                .status
                .success());
        };
        let client = async_nats::connect(&url).await.expect("connect");
        let js = jetstream::new(client);
        let name = format!("P61_{}", new_event_id().replace('-', ""));
        let subject = format!("p61.{}.tracking-events", name);
        js.create_stream(jetstream::stream::Config {
            name: name.clone(),
            subjects: vec![subject.clone()],
            ..Default::default()
        })
        .await
        .expect("create stream");
        let producer = NatsProducer {
            js: js.clone(),
            subject,
        };

        docker("stop");
        let event = sample(new_event_id());
        let publishing = tokio::spawn({
            let producer = producer.clone();
            let event = event.clone();
            async move { producer.publish(event).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        docker("start");
        publishing.await.expect("publish task");

        let mut stream = js.get_stream(&name).await.expect("stream");
        let stored = stream.info().await.expect("info").state.messages;
        assert_eq!(stored, 1, "the event must land exactly once after recovery");
        js.delete_stream(&name).await.expect("cleanup");
    }
}
