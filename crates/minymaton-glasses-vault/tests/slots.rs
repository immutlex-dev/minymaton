use axum::body::Body;
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use minymaton_glasses_vault::{VaultState, router};
use serde_json::{Value, json};
use tempfile::tempdir;
use tower::ServiceExt;

async fn read_json(resp: axum::response::Response) -> (StatusCode, Value) {
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn create_get_put_and_reject_unknown_slot() {
    let dir = tempdir().unwrap();
    let app = router(VaultState::open(dir.path()).unwrap());

    let (status, created) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/slots")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "state": { "activeBusId": "team", "credentials": { "team": { "bearerToken": "tok1" } } } }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let key = created["key"].as_str().unwrap().to_owned();
    assert!(key.len() >= 32);

    // Raw key must not appear as a filename on disk (hashed via SHA-256).
    let entries: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries.len(), 1);
    assert!(!entries[0].contains(&key));

    let (status, fetched) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/slots/{key}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        fetched["state"]["credentials"]["team"]["bearerToken"],
        json!("tok1")
    );

    let (status, updated) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/slots/{key}"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "state": { "activeBusId": "personal", "credentials": { "personal": { "bearerToken": "tok2" } } } }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(updated["state"]["activeBusId"], json!("personal"));

    let (status, _) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/slots/nonexistent_0123456789abcdef0123456789abcdef")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "state": {} }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
