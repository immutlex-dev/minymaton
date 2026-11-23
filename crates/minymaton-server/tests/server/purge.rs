use crate::common::{
    Lifecycle, McpClient, RESULT_LIMIT, Server, payloads, receive_args,
};
use chrono::{DateTime, FixedOffset, SecondsFormat};
use rmcp::model::ProtocolVersion;
use serde_json::{Value, json};

fn modern() -> Lifecycle {
    Lifecycle::Initialize(ProtocolVersion::V_2025_11_25)
}

fn offset_cutoff(timestamp: &str, before_micros: i64) -> String {
    let value = DateTime::parse_from_rfc3339(timestamp).expect("stored RFC 3339 timestamp");
    let eastern = FixedOffset::west_opt(5 * 60 * 60).expect("valid offset");
    value
        .with_timezone(&eastern)
        .checked_sub_signed(chrono::Duration::microseconds(before_micros))
        .expect("timestamp has a representable predecessor")
        .to_rfc3339_opts(SecondsFormat::Micros, false)
}

async fn publish_after(
    client: &McpClient,
    stream: &str,
    previous: &str,
    prefix: &str,
    payload: Value,
) -> (Value, u64) {
    let mut at_or_before = 0;
    for index in 0..128 {
        let published = client
            .publish(
                stream,
                &format!("{prefix}-{index}"),
                payload.clone(),
            )
            .await;
        if published["published_at"].as_str().expect("published_at") > previous {
            return (published, at_or_before);
        }
        at_or_before += 1;
    }
    panic!("the real server never advanced published_at beyond {previous}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purge_uses_an_absolute_cutoff_and_invalidates_pending_batches() {
    let server = Server::start().await;
    let client = server.client(modern()).await;
    client.create_stream("purge-orders").await;
    let reader = client
        .create_subscription("purge-orders", "reader")
        .await;

    let old = client
        .publish(
            "purge-orders",
            "old",
            json!({"phase": "equal cutoff"}),
        )
        .await;
    let pending = client
        .call(
            "receive",
            receive_args(&reader, 10, RESULT_LIMIT as u64, 0),
        )
        .await
        .ok();
    assert_eq!(pending["events"][0]["message_id"], old["message_id"]);

    let missing = client
        .call("purge", json!({"streams": ["purge-orders"]}))
        .await
        .err();
    assert_eq!(missing["code"], "invalid_arguments");
    let no_timezone = client
        .call(
            "purge",
            json!({
                "streams": ["purge-orders"],
                "cutoff": "2026-11-23T09:40:42.043",
            }),
        )
        .await
        .err();
    assert_eq!(no_timezone["code"], "invalid_arguments");

    let (newer, same_millisecond) = publish_after(
        &client,
        "purge-orders",
        old["published_at"].as_str().expect("published_at"),
        "newer",
        json!({"phase": "newer than cutoff"}),
    )
    .await;
    let exact_cutoff =
        offset_cutoff(old["published_at"].as_str().expect("published_at"), 0);

    let purged = client
        .call(
            "purge",
            json!({
                "streams": ["purge-orders"],
                "cutoff": exact_cutoff,
            }),
        )
        .await
        .ok();
    assert_eq!(purged["status"], "purged");
    assert_eq!(purged["cutoff"], exact_cutoff);
    assert_eq!(purged["streams"][0]["stream"], "purge-orders");
    assert_eq!(
        purged["streams"][0]["deleted_count"].as_u64().expect("count"),
        same_millisecond + 1
    );
    assert_eq!(purged["streams"][0]["invalidated_batches"], 1);

    let invalid_ack = client
        .call(
            "receive",
            json!({
                "handle": reader,
                "max_events": 0,
                "ack": pending["batch_id"],
            }),
        )
        .await
        .err();
    assert_eq!(invalid_ack["code"], "invalid_ack");

    let retained = client
        .call(
            "receive",
            receive_args(&reader, 10, RESULT_LIMIT as u64, 0),
        )
        .await
        .ok();
    assert_eq!(
        payloads(&retained),
        vec![json!({"phase": "newer than cutoff"})]
    );
    let acked = client
        .call(
            "receive",
            json!({
                "handle": reader,
                "max_events": 0,
                "ack": retained["batch_id"],
            }),
        )
        .await
        .ok();
    assert_eq!(acked["ack_result"]["outcome"], "committed");

    let retained_timestamp = newer["published_at"].as_str().expect("published_at");
    let (one_microsecond_newer, _) = publish_after(
        &client,
        "purge-orders",
        retained_timestamp,
        "one-microsecond-newer",
        json!({"phase": "cutoff plus one microsecond"}),
    )
    .await;
    let cutoff = offset_cutoff(
        one_microsecond_newer["published_at"]
            .as_str()
            .expect("published_at"),
        1,
    );
    let kept = client
        .call(
            "purge",
            json!({"streams": ["purge-orders"], "cutoff": cutoff}),
        )
        .await
        .ok();
    assert!(
        kept["streams"][0]["deleted_count"]
            .as_u64()
            .expect("count")
            >= 1
    );
    assert_eq!(kept["streams"][0]["invalidated_batches"], 0);

    let plus_one = client
        .call(
            "receive",
            receive_args(&reader, 10, RESULT_LIMIT as u64, 0),
        )
        .await
        .ok();
    assert_eq!(
        payloads(&plus_one),
        vec![json!({"phase": "cutoff plus one microsecond"})],
    );
    client
        .call(
            "receive",
            json!({
                "handle": reader,
                "max_events": 0,
                "ack": plus_one["batch_id"],
            }),
        )
        .await
        .ok();

    let duplicate_ack = client
        .call(
            "receive",
            json!({
                "handle": reader,
                "max_events": 0,
                "ack": retained["batch_id"],
            }),
        )
        .await
        .ok();
    assert_eq!(duplicate_ack["ack_result"]["outcome"], "already_acked");

    client.create_stream("purge-other").await;
    let other_reader = client
        .create_subscription("purge-other", "reader")
        .await;
    client
        .publish(
            "purge-other",
            "multi-other",
            json!({"phase": "multi stream"}),
        )
        .await;
    let refused = client
        .call(
            "purge",
            json!({
                "streams": ["purge-other", "missing-stream"],
                "cutoff": "9999-12-31T23:59:59Z",
            }),
        )
        .await
        .err();
    assert_eq!(refused["code"], "stream_not_found");
    let rollback_proof = client
        .call(
            "receive",
            receive_args(&other_reader, 10, RESULT_LIMIT as u64, 0),
        )
        .await
        .ok();
    assert_eq!(
        payloads(&rollback_proof),
        vec![json!({"phase": "multi stream"})]
    );
    client
        .call(
            "receive",
            json!({
                "handle": other_reader,
                "max_events": 0,
                "ack": rollback_proof["batch_id"],
            }),
        )
        .await
        .ok();
    client
        .publish(
            "purge-other",
            "multi-other-2",
            json!({"phase": "multi stream two"}),
        )
        .await;
    client
        .publish(
            "purge-orders",
            "multi-orders",
            json!({"phase": "multi stream one"}),
        )
        .await;
    let multi = client
        .call(
            "purge",
            json!({
                "streams": ["purge-orders", "purge-other"],
                "cutoff": "9999-12-31T23:59:59Z",
            }),
        )
        .await
        .ok();
    assert_eq!(multi["streams"].as_array().expect("streams").len(), 2);
    assert_eq!(multi["streams"][0]["stream"], "purge-orders");
    assert_eq!(multi["streams"][0]["deleted_count"], 2);
    assert_eq!(multi["streams"][1]["stream"], "purge-other");
    assert_eq!(multi["streams"][1]["deleted_count"], 2);

    client.create_stream("purge-parked").await;
    let parked_handle = client
        .create_subscription("purge-parked", "parked")
        .await;
    let suppressed = client
        .call(
            "publish",
            json!({
                "stream": "purge-parked",
                "idempotency_key": "suppressed",
                "from": "parked",
                "payload": {"phase": "suppressed history"},
            }),
        )
        .await
        .ok();
    let mut parked = client
        .start(
            "receive",
            receive_args(&parked_handle, 10, RESULT_LIMIT as u64, 25_000),
        )
        .await;
    parked.window_open().await;
    client
        .call(
            "purge",
            json!({
                "streams": ["purge-parked"],
                "cutoff": suppressed["published_at"],
            }),
        )
        .await
        .ok();
    client
        .publish(
            "purge-parked",
            "parked-newer",
            json!({"phase": "woke after purge"}),
        )
        .await;
    let parked_result = parked.finish().await.ok();
    assert_eq!(
        payloads(&parked_result),
        vec![json!({"phase": "woke after purge"})]
    );

    let streams = client.call("stream", json!({"action": "list"})).await.ok();
    assert!(
        streams["streams"]
            .as_array()
            .expect("streams")
            .iter()
            .any(|stream: &Value| stream == "purge-orders"),
        "purge removed the stream: {streams:#}"
    );
    let subscriptions = client
        .call(
            "subscription",
            json!({"action": "list", "stream": "purge-orders"}),
        )
        .await
        .ok();
    assert!(
        subscriptions["subscriptions"]
            .as_array()
            .expect("subscriptions")
            .iter()
            .any(|subscription| subscription["label"] == "reader"),
        "purge removed the subscription: {subscriptions:#}"
    );
}
