use anyhow::{Result, ensure};
use rdkafka::{
    ClientConfig, Message,
    consumer::{BaseConsumer, CommitMode, Consumer},
    producer::{FutureProducer, FutureRecord},
};
use serde_json::Value;
use std::time::{Duration, Instant};

#[tokio::test]
#[ignore = "explicit disposable Kafka lab only"]
async fn probe_kafka() -> Result<()> {
    let features = ClientConfig::new()
        .create_native_config()?
        .get("builtin.features")?;
    println!(
        "librdkafka {} features {}",
        rdkafka::util::get_rdkafka_version().1,
        features
    );
    ensure!(
        features.split(',').any(|name| name == "ssl"),
        "TLS unavailable"
    );
    let p: Value = serde_json::from_slice(&std::fs::read(std::env::var("FRANZFER_LAB")?)?)?;
    let get = |k: &str| p[k].as_str().unwrap();
    let role = |r: &str| {
        let mut cfg = ClientConfig::new();
        let a = &p["roles"][r];
        cfg.set("bootstrap.servers", get("bootstrap"))
            .set("security.protocol", "ssl")
            .set("ssl.ca.location", get("ca"))
            .set("ssl.certificate.location", a["cert"].as_str().unwrap())
            .set("ssl.key.location", a["key"].as_str().unwrap())
            .set("message.timeout.ms", "8000");
        cfg
    };
    let topic = get("topic");
    let producer: FutureProducer = role("gateway")
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .create()?;
    let mut cfg = role("archive");
    cfg.set("group.id", p["roles"]["archive"]["group"].as_str().unwrap())
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest");
    let id = franzfer_core::new_id();
    let record = || {
        FutureRecord::to(topic)
            .key(&id[..])
            .payload(&b"franzfer-probe"[..])
    };
    let meta = producer
        .send(record(), Duration::from_secs(5))
        .await
        .map_err(|(e, _)| e)?;
    let c: BaseConsumer = cfg.create()?;
    c.subscribe(&[topic])?;
    let start = Instant::now();
    loop {
        ensure!(
            start.elapsed() < Duration::from_secs(45),
            "probe not received"
        );
        if let Some(msg) = c.poll(Duration::from_millis(200)) {
            let msg = msg?;
            if msg.key() == Some(&id[..]) {
                ensure!(msg.payload() == Some(&b"franzfer-probe"[..]));
                c.commit_message(&msg, CommitMode::Sync)?;
                break;
            }
        }
    }
    drop(c);
    let reopened: BaseConsumer = cfg.create()?;
    let mut query = rdkafka::TopicPartitionList::new();
    query.add_partition(topic, meta.partition);
    let pos = reopened.committed_offsets(query, Duration::from_secs(10))?;
    ensure!(pos.elements()[0].offset() == rdkafka::Offset::Offset(meta.offset + 1));
    let denied: FutureProducer = role("archive").create()?;
    let (error, _) = denied
        .send(record(), Duration::from_secs(2))
        .await
        .unwrap_err();
    ensure!(
        error.rdkafka_error_code()
            == Some(rdkafka::error::RDKafkaErrorCode::TopicAuthorizationFailed)
    );
    let bad = role("archive")
        .set(
            "ssl.ca.location",
            p["roles"]["archive"]["cert"].as_str().unwrap(),
        )
        .create::<BaseConsumer>()?;
    ensure!(
        bad.fetch_metadata(Some(topic), Duration::from_secs(4))
            .is_err()
    );
    Ok(())
}
