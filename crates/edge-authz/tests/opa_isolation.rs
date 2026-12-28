#![allow(clippy::unwrap_used)]
//! Verifies that isolating `permit/user_permissions` into a second OPA
//! process keeps primary `/allowed` checks healthy even if the isolated OPA
//! dies (e.g. from the vendor OPA 0.8.12 `all_user_roles` panic, ADR-011).

use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header::AUTHORIZATION, header::CONTENT_TYPE, Request, StatusCode};
use edge_authz::{public_router, AuthzConfig, AuthzState};
use edge_config::Secret;
use edge_health::HealthState;
use tower::ServiceExt;

struct OpaChild(Child);

impl Drop for OpaChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

async fn spawn_opa(bin: &str, port: u16, rego: &std::path::Path) -> OpaChild {
    let child = Command::new(bin)
        .args([
            "run",
            "--server",
            "--addr",
            &format!("127.0.0.1:{port}"),
            rego.to_str().unwrap(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn opa");
    let guard = OpaChild(child);
    for _ in 0..60 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(100)).await;
            return guard;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("OPA on port {port} did not become healthy");
}

#[tokio::test]
async fn primary_opa_checks_survive_isolated_opa_crash() {
    let Ok(opa_bin) = std::env::var("NEXUS_TEST_OPA_BIN") else {
        eprintln!("NOT RUN: NEXUS_TEST_OPA_BIN not set");
        return;
    };
    let dir = std::env::temp_dir().join(format!("opa-iso-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let rego = dir.join("policy.rego");
    std::fs::write(
        &rego,
        r#"package permit
check := {"allow": true}
user_permissions := {"permissions": {"doc:1": {"permissions": ["doc:read"]}}}
"#,
    )
    .unwrap();

    let primary_port = free_port();
    let isolated_port = free_port();
    let _primary = spawn_opa(&opa_bin, primary_port, &rego).await;
    let isolated = spawn_opa(&opa_bin, isolated_port, &rego).await;

    let state = AuthzState::new(
        AuthzConfig {
            opa_base_url: format!("http://127.0.0.1:{primary_port}"),
            user_permissions_opa_base_url: Some(format!("http://127.0.0.1:{isolated_port}")),
            opa_bearer: None,
            api_key: Some(Secret::from("test-key".to_string())),
            debug: false,
            decision_timeout: Duration::from_secs(2),
            list_timeout: Duration::from_secs(2),
            cache: None,
        },
        Arc::new(HealthState::new(None)),
    );
    state.set_env_id(Some("env-1".to_string()));
    let router = public_router(state);

    let post = |uri: &str, body: &str| {
        Request::builder()
            .method("POST")
            .uri(uri)
            .header(AUTHORIZATION, "Bearer test-key")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };

    // 1. Both primary (/allowed) and isolated (/user-permissions) answer 200 OK.
    let r1 = router
        .clone()
        .oneshot(post(
            "/allowed",
            r#"{"user":{"key":"alice"},"action":"read","resource":{"type":"doc","key":"1","tenant":"default"}}"#,
        ))
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);

    let r2 = router
        .clone()
        .oneshot(post("/user-permissions", r#"{"user":{"key":"alice"}}"#))
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);

    // 2. Kill the isolated OPA (simulating a vendor all_user_roles SIGSEGV).
    drop(isolated);

    // 3. /user-permissions fails cleanly, while /allowed on primary OPA STILL answers 200 OK.
    let r3 = router
        .clone()
        .oneshot(post("/user-permissions", r#"{"user":{"key":"alice"}}"#))
        .await
        .unwrap();
    assert!(r3.status().is_server_error());

    let r4 = router
        .oneshot(post(
            "/allowed",
            r#"{"user":{"key":"alice"},"action":"read","resource":{"type":"doc","key":"1","tenant":"default"}}"#,
        ))
        .await
        .unwrap();
    assert_eq!(r4.status(), StatusCode::OK);

    let _ = std::fs::remove_dir_all(&dir);
}
