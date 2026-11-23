use crate::common::{Lifecycle, RESULT_LIMIT, Server, payloads, receive_args};
use rmcp::model::ProtocolVersion;
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purge_refuses_non_monotonic_sqlite_history_atomically() {
    let mut server = Server::start().await;
    let client = server
        .client(Lifecycle::Initialize(ProtocolVersion::V_2025_11_25))
        .await;
    client.create_stream("non-monotonic").await;
    let handle = client.create_subscription("non-monotonic", "reader").await;
    client
        .publish("non-monotonic", "newer-first", json!({"phase": "newer"}))
        .await;
    client
        .publish("non-monotonic", "older-second", json!({"phase": "older"}))
        .await;
    client.create_stream("clock-step").await;
    client
        .publish(
            "clock-step",
            "future-before-restart",
            json!({"phase": "seed"}),
        )
        .await;
    server.stop();
    let database = rusqlite::Connection::open(server.db_path()).expect("open SQLite fixture");
    database
        .execute(
            "UPDATE events SET published_at = '2026-01-02T00:00:00.000Z'
             WHERE stream_id = (SELECT id FROM streams WHERE name = 'non-monotonic')
               AND sequence = 1",
            [],
        )
        .expect("set newer timestamp on first sequence");
    database
        .execute(
            "UPDATE events SET published_at = '2026-01-01T00:00:00.000Z'
             WHERE stream_id = (SELECT id FROM streams WHERE name = 'non-monotonic')
               AND sequence = 2",
            [],
        )
        .expect("set older timestamp on second sequence");
    database
        .execute(
            "UPDATE events SET published_at = '2099-01-01T00:00:00.000Z'
             WHERE stream_id = (SELECT id FROM streams WHERE name = 'clock-step')
               AND sequence = 1",
            [],
        )
        .expect("step the clock backwards relative to stored history");
    database
        .execute(
            "UPDATE streams SET last_published_at = '2099-01-01T00:00:00.000Z'
             WHERE name = 'clock-step'",
            [],
        )
        .expect("persist the simulated stream clock");
    drop(database);
    server.restart().await;
    let client = server
        .client(Lifecycle::Initialize(ProtocolVersion::V_2025_11_25))
        .await;
    let clock_step = client
        .publish(
            "clock-step",
            "after-restart",
            json!({"phase": "same-or-later"}),
        )
        .await;
    assert_eq!(
        clock_step["published_at"], "2099-01-01T00:00:00.000Z",
        "a publish followed a backward clock step"
    );

    let refused = client
        .call(
            "purge",
            json!({
                "streams": ["non-monotonic"],
                "cutoff": "2026-01-01T12:00:00Z",
            }),
        )
        .await
        .err();
    assert_eq!(refused["code"], "invalid_arguments");
    assert_eq!(refused["details"]["deleted_count"], 0);
    assert_eq!(
        refused["details"]["reason"],
        "eligible_message_follows_newer_message"
    );
    let retained = client
        .call("receive", receive_args(&handle, 10, RESULT_LIMIT as u64, 0))
        .await
        .ok();
    assert_eq!(
        payloads(&retained),
        vec![json!({"phase": "newer"}), json!({"phase": "older"})]
    );
    client
        .call(
            "receive",
            json!({
                "handle": handle,
                "max_events": 0,
                "ack": retained["batch_id"],
            }),
        )
        .await
        .ok();

    let still_refused = client
        .call(
            "purge",
            json!({
                "streams": ["non-monotonic"],
                "cutoff": "2025-12-31T23:59:59Z",
            }),
        )
        .await
        .err();
    assert_eq!(still_refused["code"], "invalid_arguments");
    assert_eq!(still_refused["details"]["deleted_count"], 0);

    client.create_stream("monotonic").await;
    client
        .publish("monotonic", "first", json!({"phase": "first"}))
        .await;
    client
        .publish("monotonic", "second", json!({"phase": "second"}))
        .await;
    let purged = client
        .call(
            "purge",
            json!({
                "streams": ["monotonic"],
                "cutoff": "9999-12-31T23:59:59Z",
            }),
        )
        .await
        .ok();
    assert_eq!(purged["streams"][0]["deleted_count"], 2);
    let untouched = client
        .call("receive", receive_args(&handle, 10, RESULT_LIMIT as u64, 0))
        .await
        .ok();
    assert_eq!(untouched["status"], "empty");
    let streams = client.call("stream", json!({"action": "list"})).await.ok();
    assert!(
        streams["streams"]
            .as_array()
            .expect("streams")
            .contains(&json!("non-monotonic"))
    );
}
