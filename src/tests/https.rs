//! Loopback HTTPS with ephemeral credentials. Exercise the real REST client,
//! including OAuth, a queued query, token rotation and fresh signed links.
use super::*;
use std::{
    fs,
    os::unix::fs::symlink,
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer},
};

use crate::transport::Meter;

struct BudgetMeter {
    budget: Budget,
    requests: AtomicU64,
    bytes: AtomicU64,
}
impl BudgetMeter {
    fn new(limit: u64) -> Self {
        Self {
            budget: Budget {
                deadline: timestamp(now().seconds + 90).into(),
                max_source_requests: Some(limit),
                ..Default::default()
            },
            requests: AtomicU64::default(),
            bytes: AtomicU64::default(),
        }
    }
}
impl Meter for BudgetMeter {
    fn budget(&self) -> &Budget {
        &self.budget
    }
    fn source_request(&self) -> Result<()> {
        if self.requests.fetch_add(1, Ordering::Relaxed) >= self.budget.max_source_requests.unwrap()
        {
            return Err(Failure::invalid("BUDGET_EXCEEDED", "fixture limit"));
        }
        Ok(())
    }
    fn require_source_capacity(&self, n: u64) -> Result<()> {
        if n > 1024 * 1024 {
            return Err(changed());
        }
        Ok(())
    }
    fn source_bytes(&self, n: u64) -> Result<()> {
        self.bytes.fetch_add(n, Ordering::Relaxed);
        Ok(())
    }
}

struct Reply {
    method: &'static str,
    path: String,
    auth: Option<&'static str>,
    status: u16,
    body: Vec<u8>,
    expected: Option<String>,
}
fn request(method: &'static str, path: &str, auth: Option<&'static str>, body: Value) -> Reply {
    Reply {
        method,
        path: path.to_owned(),
        auth,
        status: 200,
        body: serde_json::to_vec(&body).unwrap(),
        expected: None,
    }
}
fn exchange(jwt: &str, token: &str) -> Reply {
    let mut response = request(
        "POST",
        "/oidc/v1/token",
        None,
        json!({"access_token":token,"token_type":"Bearer","expires_in":600}),
    );
    response.expected = Some(format!("subject_token={jwt}"));
    response
}

async fn server(replies: Vec<Reply>) -> (reqwest::Client, tokio::task::JoinHandle<()>) {
    let cert = rcgen::generate_simple_self_signed(vec![WORKSPACE.into(), STORAGE.into()]).unwrap();
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.cert.der().clone()],
            PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        )
        .unwrap();
    let tls = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = transport::builder()
        .resolve(WORKSPACE, addr)
        .resolve(STORAGE, addr)
        .add_root_certificate(reqwest::Certificate::from_der(cert.cert.der()).unwrap())
        .timeout(std::time::Duration::from_secs(3))
        .build()
        .unwrap();
    let worker = tokio::spawn(async move {
        for expected in replies {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(tls.accept(stream).await.unwrap());
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert_eq!(
                line,
                format!("{} {} HTTP/1.1\r\n", expected.method, expected.path)
            );
            let mut headers = std::collections::HashMap::new();
            loop {
                let mut line = String::new();
                assert!(stream.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                headers.insert(name.to_lowercase(), value.trim().to_owned());
            }
            let storage = expected.path.starts_with("/signed");
            assert_eq!(headers["host"], if storage { STORAGE } else { WORKSPACE });
            assert_eq!(
                headers.get("authorization").map(String::as_str),
                expected.auth
            );
            let size = headers
                .get("content-length")
                .map_or(0, |n| n.parse().unwrap());
            let mut body = vec![0; size];
            stream.read_exact(&mut body).await.unwrap();
            if let Some(value) = expected.expected {
                assert!(String::from_utf8(body).unwrap().contains(&value))
            }
            let response = format!(
                "HTTP/1.1 {} Reply\r\nContent-Length: {}\r\nConnection: close\r\nRetry-After: 0\r\n\r\n",
                expected.status,
                expected.body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.write_all(&expected.body).await.unwrap();
            stream.shutdown().await.unwrap();
        }
    });
    (client, worker)
}

#[tokio::test]
async fn federation_polls_once_then_another_replica_recovers_chunk_zero() {
    let bytes = stream();
    let mut throttled = request(
        "GET",
        "/api/2.1/unity-catalog/tables/main.retail.invoices",
        Some("Bearer first"),
        json!({}),
    );
    throttled.status = 429;
    let metadata = || {
        request(
            "GET",
            "/api/2.1/unity-catalog/tables/main.retail.invoices",
            Some("Bearer first"),
            table(),
        )
    };
    let mut submit = request(
        "POST",
        "/api/2.0/sql/statements",
        Some("Bearer first"),
        json!({"statement_id":ID,"status":{"state":"PENDING"}}),
    );
    submit.expected = Some("SELECT `amount` FROM `main`.`retail`.`invoices`".to_owned());
    let poll = request(
        "GET",
        &format!("/api/2.0/sql/statements/{ID}"),
        Some("Bearer first"),
        json!({
            "statement_id":ID,"status":{"state":"SUCCEEDED"},"manifest":manifest(bytes.len()),
            "result":{"external_links":[{"external_link":"never-store-this-link"}]}
        }),
    );
    let signed = |version: &str| {
        request(
            "GET",
            &format!("/api/2.0/sql/statements/{ID}/result/chunks/0"),
            Some("Bearer rotated"),
            json!({"external_links":[{"chunk_index":0,"row_offset":0,"row_count":3,"byte_count":bytes.len(),"external_link":format!("https://{STORAGE}/signed?sig={version}")}]}),
        )
    };
    let mut expired = request("GET", "/signed?sig=expired", None, json!({}));
    expired.status = 403;
    let mut fresh = request("GET", "/signed?sig=fresh", None, json!({}));
    fresh.body = bytes.to_vec();
    let (client, worker) = server(vec![
        exchange("first.jwt.test", "first"),
        throttled,
        metadata(),
        submit,
        poll,
        metadata(),
        exchange("rotated.jwt.test", "rotated"),
        signed("expired"),
        expired,
        signed("fresh"),
        fresh,
    ])
    .await;
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("token");
    let replica = || {
        let mut db = source();
        db.api.workspace = client.clone();
        db.api.storage = client.clone();
        db.api.jwt_file = file.clone();
        db
    };
    let meter = BudgetMeter::new(11);
    fs::write(&file, "first.jwt.test").unwrap();
    let first = replica();
    let (_, view) = first
        .freeze(
            "retail".into(),
            "invoices".into(),
            &ExecutionInput::default(),
            &meter,
        )
        .await
        .unwrap();
    assert!(!String::from_utf8_lossy(&view.snapshot_descriptor).contains("never-store"));
    drop(first);
    let second = replica();
    fs::write(&file, "rotated.jwt.test").unwrap();
    let s = second.open(&view).unwrap();
    let session = second.session(&meter).await.unwrap();
    assert_eq!(
        session
            .read_chunk(&s.statement_id, &s.chunks[0])
            .await
            .unwrap(),
        bytes
    );
    assert_eq!(meter.requests.load(Ordering::Relaxed), 11);
    assert!(meter.bytes.load(Ordering::Relaxed) > bytes.len() as u64);
    worker.await.unwrap();
}

#[tokio::test]
async fn pat_identity_and_submission_fail_closed_without_replay() {
    let mut submit = request(
        "POST",
        "/api/2.0/sql/statements",
        Some("Bearer private-test"),
        json!({"message":"do-not-log-this"}),
    );
    submit.status = 503;
    let me = |principal: &str| {
        request(
            "GET",
            "/api/2.0/preview/scim/v2/Me",
            Some("Bearer private-test"),
            json!({"userName":principal}),
        )
    };
    let (client, worker) = server(vec![me("wrong"), me("analyst@example.org"), submit]).await;
    let root = tempfile::tempdir().unwrap();
    let generation = root.path().join("generation");
    fs::create_dir(&generation).unwrap();
    fs::write(generation.join("token"), "private-test").unwrap();
    symlink("generation", root.path().join("..data")).unwrap();
    let doc: Value = serde_json::from_str(include_str!("../../examples/retail-pat.json")).unwrap();
    let mut b = binding();
    b["bindings"][0]["connection"] = doc["spec"].clone();
    let mut db = config(doc["spec"].clone(), b, "analytics", 7).unwrap();
    db.api.workspace = client;
    db.api.secret_root = root.path().to_path_buf();
    let meter = BudgetMeter::new(3);
    assert!(db.session(&meter).await.is_err());
    let session = db.session(&meter).await.unwrap();
    let err = session
        .query("retail", "invoices", &columns(), None)
        .await
        .unwrap_err();
    assert_eq!(err.reason(), "STATEMENT_OUTCOME_UNKNOWN");
    assert!(!format!("{err:?}").contains("do-not-log-this"));
    fs::write(generation.join("client-secret"), "conflict").unwrap();
    assert!(db.session(&meter).await.is_err());
    assert_eq!(meter.requests.load(Ordering::Relaxed), 3);
    worker.await.unwrap();
}

#[tokio::test]
async fn oauth_client_credentials_probe_checks_session_user_and_table_access() {
    let principal = "11111111-2222-3333-4444-555555555555";
    let mut exchange = request(
        "POST",
        "/oidc/v1/token",
        Some("Basic MTExMTExMTEtMjIyMi0zMzMzLTQ0NDQtNTU1NTU1NTU1NTU1OmV4YW1wbGUtc2VjcmV0"),
        json!({"access_token":"example-access-token","token_type":"Bearer","expires_in":3600}),
    );
    exchange.expected = Some("grant_type=client_credentials".into());
    let auth = Some("Bearer example-access-token");
    let browse = request(
        "GET",
        "/api/2.1/unity-catalog/tables?catalog_name=main&schema_name=retail&max_results=1&omit_columns=true",
        auth,
        json!({"tables":[table()],"next_page_token":"more"}),
    );
    let mut probe = request(
        "POST",
        "/api/2.0/sql/statements",
        auth,
        json!({
            "statement_id":ID,"status":{"state":"SUCCEEDED"},
            "manifest":{"format":"JSON_ARRAY","schema":{"column_count":1,"columns":[{"name":"session_user()","type_name":"STRING","position":0}]},
            "total_chunk_count":1,"total_row_count":1,"truncated":false,"chunks":[{"chunk_index":0,"row_offset":0,"row_count":1}]},
            "result":{"data_array":[[principal]]}
        }),
    );
    probe.expected = Some("SELECT session_user()".into());
    let (client, worker) = server(vec![exchange, browse, probe]).await;
    let root = tempfile::tempdir().unwrap();
    let generation = root.path().join("generation");
    fs::create_dir(&generation).unwrap();
    fs::write(generation.join("client-secret"), "example-secret").unwrap();
    symlink("generation", root.path().join("..data")).unwrap();
    let mut connection = example();
    connection["authMode"] = json!("oauthM2M");
    connection["credentialsSecretRef"] = json!({"name":"reader"});
    let mut bindings = binding();
    bindings["bindings"][0]["connection"] = connection.clone();
    let mut db = config(connection, bindings, "analytics", 7).unwrap();
    db.api.workspace = client;
    db.api.secret_root = root.path().to_path_buf();
    let meter = BudgetMeter::new(3);
    let session = db.session(&meter).await.unwrap();
    let page = session.tables("retail", 1, &[]).await.unwrap();
    assert_eq!(page.next_page_token, b"more");
    assert_eq!(page.entries[0].display_name, "invoices");
    session.probe_warehouse().await.unwrap();
    worker.await.unwrap();
}
