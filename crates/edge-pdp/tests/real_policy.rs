//! The policy on its whole way: published at a hub, through the edge, into
//! the engine, and out as a decision. The binary, the vendor build of OPA
//! and the nats-server are the real ones. The hub is a local nats-server
//! with the streams and consumers of the control plane, and the policy is
//! the small one below.
//!
//! `NEXUS_TEST_OPA_BIN` and `NEXUS_TEST_NATS_BIN` name the binaries.
//! Without them the test says so on stderr and proves nothing.

#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

#[path = "../src/policy/archive.rs"]
mod archive;

const ENV: &str = "0123456789abcdef0123456789abcdef";
const LISTENER_TOKEN: &str = "synthetic-listener-token";
/// How long any one step may take.
const STEP: Duration = Duration::from_secs(60);

const POLICY: &str = r#"package permit.check

import rego.v1

revision := @REVISION@

default allow := false

types := {name: {"derived_roles": {}} | some name, _ in data.data.schema.resource_types}

actor := concat("", ["__user:", input.user.key])

tenant := concat("", ["__tenant:", input.resource.tenant])

roles := permitio.query_engine.user_roles(input.context.env_id, actor, tenant, types, {"timeout": 20000}).roles

allow if {
	some role in roles
	input.action in data.data.schema.role_permissions[role][input.resource.type]
}
"#;

fn policy_bundle(rego: &str) -> Vec<u8> {
    let files: [(&str, &[u8]); 2] = [
        (".manifest", br#"{"roots":["permit"],"rego_version":1}"#),
        ("permit/check.rego", rego.as_bytes()),
    ];
    archive::pack(&files).unwrap()
}

fn policy(revision: u32) -> Vec<u8> {
    policy_bundle(&POLICY.replace("@REVISION@", &revision.to_string()))
}

fn free_ports<const N: usize>() -> [u16; N] {
    let listeners: Vec<std::net::TcpListener> = (0..N)
        .map(|_| std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap())
        .collect();
    let mut ports = [0u16; N];
    for (slot, listener) in ports.iter_mut().zip(&listeners) {
        *slot = listener.local_addr().unwrap().port();
    }
    drop(listeners);
    ports
}

fn free_port() -> u16 {
    free_ports::<1>()[0]
}

/// A child of the test that does not outlive it.
struct Proc(Child);

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One plain connection to the hub.
struct Nats {
    stream: BufReader<TcpStream>,
    requests: u32,
}

impl Nats {
    async fn connect(port: u16, subject: &str) -> Option<Self> {
        let stream = TcpStream::connect(("127.0.0.1", port)).await.ok()?;
        let mut nats = Self { stream: BufReader::new(stream), requests: 0 };
        let hello = format!("CONNECT {{\"verbose\":false}}\r\nSUB {subject} 1\r\nPING\r\n");
        nats.send(hello.as_bytes()).await;
        Some(nats)
    }

    async fn send(&mut self, bytes: &[u8]) {
        self.stream.get_mut().write_all(bytes).await.unwrap();
    }

    async fn publish(&mut self, subject: &str, reply: &str, payload: &[u8]) {
        let mut frame = format!("PUB {subject} {reply} {}\r\n", payload.len()).into_bytes();
        frame.extend_from_slice(payload);
        frame.extend_from_slice(b"\r\n");
        self.send(&frame).await;
    }

    /// The next message as subject, reply subject and payload; `None` at
    /// the end of the connection.
    async fn next(&mut self) -> Option<(String, String, Vec<u8>)> {
        loop {
            let mut line = String::new();
            if self.stream.read_line(&mut line).await.ok()? == 0 {
                return None;
            }
            let fields: Vec<&str> = line.split_whitespace().collect();
            match fields.first() {
                Some(&"PING") => self.send(b"PONG\r\n").await,
                Some(&"MSG") => {
                    let mut payload = vec![0; fields.last()?.parse::<usize>().ok()? + 2];
                    self.stream.read_exact(&mut payload).await.ok()?;
                    payload.truncate(payload.len() - 2);
                    let reply = if fields.len() == 5 { fields[3] } else { "" };
                    return Some((fields[1].to_string(), reply.to_string(), payload));
                }
                Some(&"-ERR") => panic!("the hub: {line}"),
                _ => {}
            }
        }
    }

    async fn request(&mut self, subject: &str, payload: &[u8]) -> Value {
        self.requests += 1;
        let inbox = format!("_TEST.{}", self.requests);
        self.publish(subject, &inbox, payload).await;
        loop {
            let (subject, _, answer) = self.next().await.expect("the hub answers");
            if subject == inbox {
                let answer: Value = serde_json::from_slice(&answer).unwrap();
                assert!(answer["error"].is_null(), "{answer}");
                return answer;
            }
        }
    }
}

fn run_openssl(dir: &Path, args: &str) {
    let output = Command::new("openssl")
        .args(args.split(' '))
        .current_dir(dir)
        .output()
        .expect("openssl makes the certificate of the hub");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

/// An unsigned token: the local hub checks none.
fn token(claims: &Value) -> String {
    let encode = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let claims = encode(claims.to_string().as_bytes());
    format!("{}.{claims}.{}", encode(br#"{"alg":"none"}"#), encode(b"none"))
}

struct Hub {
    server: Option<Proc>,
    binary: PathBuf,
    dir: PathBuf,
    port: u16,
    wss_port: u16,
    position: u64,
}

impl Hub {
    async fn start(binary: &Path, dir: &Path) -> Self {
        let dir = dir.join("hub");
        std::fs::create_dir(&dir).unwrap();
        let extensions = "basicConstraints=CA:FALSE\nsubjectAltName=IP:127.0.0.1\n";
        std::fs::write(dir.join("ext"), extensions).unwrap();
        let key = "-newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes";
        for args in [
            format!("req -x509 {key} -keyout ca.key -out ca.pem -days 2 -subj /CN=test-ca"),
            format!("req {key} -keyout hub.key -out hub.csr -subj /CN=test-hub"),
            "x509 -req -in hub.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile ext -out hub.pem".to_string(),
        ] {
            run_openssl(&dir, &args);
        }
        let [port, wss_port] = free_ports();
        let at = dir.display();
        let config = format!(
            r#"
host: 127.0.0.1
port: {port}
server_name: hub
jetstream {{ store_dir: "{at}/js" }}
mappings = {{ "HUB.API.>": "$JS.API.>" }}
leafnodes {{ host: 127.0.0.1, port: {leaf} }}
websocket {{
  host: 127.0.0.1
  port: {wss_port}
  tls {{ cert_file: "{at}/hub.pem", key_file: "{at}/hub.key" }}
}}
"#,
            leaf = free_port(),
        );
        std::fs::write(dir.join("hub.conf"), config).unwrap();
        let mut hub =
            Self { server: None, binary: binary.into(), dir, port, wss_port, position: 0 };
        hub.up().await;
        hub.provision().await;
        hub
    }

    /// Creates the streams and the consumers the signup answer names.
    async fn provision(&self) {
        let mut api = self.client().await;
        let environment = format!("$KV.POLICY_DATA.{ENV}.>");
        for (stream, subject, segment, source, filter) in [
            ("OPAL_WAL", "opal.wal.>", "wal", "wal", "opal.wal.>"),
            ("KV_POLICY_DATA", "$KV.POLICY_DATA.>", "data", "data", environment.as_str()),
            ("KV_POLICY_FILES", "$KV.POLICY_FILES.>", "kv", "kv", "$KV.POLICY_FILES.>"),
        ] {
            let mut settings = json!({"name": stream, "subjects": [subject], "storage": "file"});
            if stream != "OPAL_WAL" {
                settings["max_msgs_per_subject"] = json!(1);
            }
            let create = format!("$JS.API.STREAM.CREATE.{stream}");
            api.request(&create, settings.to_string().as_bytes()).await;
            let name = format!("{source}-source-{ENV}-edge1");
            let settings = json!({"stream_name": stream, "config": {
                "durable_name": name,
                "deliver_subject": format!("deliver.{ENV}.{segment}.edge1"),
                "deliver_policy": "all",
                "ack_policy": "explicit",
                "ack_wait": 30_000_000_000_u64,
                "max_ack_pending": 1024,
                "filter_subject": filter,
                "idle_heartbeat": 15_000_000_000_u64,
                "flow_control": true,
            }});
            let create = format!("$JS.API.CONSUMER.DURABLE.CREATE.{stream}.{name}");
            api.request(&create, settings.to_string().as_bytes()).await;
        }
    }

    /// Starts the server and the responder that accepts every signup.
    async fn up(&mut self) {
        let log = std::fs::File::create(self.dir.join("hub.log")).unwrap();
        let server = Command::new(&self.binary)
            .arg("-c")
            .arg(self.dir.join("hub.conf"))
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        self.server = Some(Proc(server));
        let mut responder = self.connect("opal.signup.>").await;
        tokio::spawn(async move {
            let consumers = ["wal", "data", "kv"].map(|kind| format!("{kind}-source-{ENV}-edge1"));
            let user_jwt = token(&json!({"name": "edge1", "sub": "UEDGE1"}));
            let answer = json!({"success": true, "user_jwt": user_jwt, "consumers": consumers});
            while let Some((_, reply, _)) = responder.next().await {
                responder.publish(&reply, "", answer.to_string().as_bytes()).await;
            }
        });
    }

    fn down(&mut self) {
        self.server = None;
    }

    async fn connect(&self, subject: &str) -> Nats {
        let end = Instant::now() + STEP;
        loop {
            if let Some(nats) = Nats::connect(self.port, subject).await {
                return nats;
            }
            assert!(Instant::now() < end, "the hub does not start");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn client(&self) -> Nats {
        self.connect("_TEST.*").await
    }

    /// Stores one value and returns once the stream has it.
    async fn put(&self, bucket: &str, key: &str, value: &[u8]) {
        let subject = format!("$KV.{bucket}.{key}");
        self.client().await.request(&subject, value).await;
    }

    async fn put_policy(&self, bundle: &[u8]) {
        self.put("POLICY_FILES", "default.bundle", bundle).await;
    }

    async fn put_schema(&self, name: &str, document: &Value) {
        let key = format!("{ENV}.data.schema.{name}");
        self.put("POLICY_DATA", &key, document.to_string().as_bytes()).await;
    }

    /// Publishes one change of the role `reader` in the tenant `t1`.
    async fn assign(&mut self, user: &str, granted: bool) {
        self.position += 1;
        let position = self.position;
        let change = |record: String, set: bool| {
            json!({
                "record": record,
                "action": if set { "set" } else { "delete" },
                "value": if set { json!({}) } else { Value::Null },
                "version": 1_700_000_000_000_000_000_u64 + position,
            })
        };
        let transaction = json!({
            "transaction_id": format!("01ARZ3NDEKTSV4RRFFQ69G5{position:03}"),
            "position": position,
            "timestamp_millis": 1_700_000_000_000_i64,
            "operations": [
                change(format!("actor:{user}"), true),
                change("instance:[__tenant,t1]".to_string(), true),
                change(format!("assigned:[{user},__tenant,t1,reader]"), granted),
            ],
        });
        let subject = format!("opal.wal.{ENV}");
        self.client().await.request(&subject, transaction.to_string().as_bytes()).await;
    }
}

/// The edge on one volume, across its restarts.
struct Edge {
    process: Option<Proc>,
    opa: PathBuf,
    nats: PathBuf,
    dir: PathBuf,
    api_key: String,
    public_port: u16,
    health_port: u16,
    opa_port: u16,
    /// `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME`.
    offline: bool,
}

/// A test that fails must not leave the children of the edge behind, so
/// the edge gets the time to end them.
impl Drop for Edge {
    fn drop(&mut self) {
        let Some(mut process) = self.process.take() else { return };
        signal(process.0.id(), libc::SIGTERM);
        let end = Instant::now() + Duration::from_secs(10);
        while matches!(process.0.try_wait(), Ok(None)) && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Edge {
    fn new(opa: &Path, nats: &Path, dir: &Path, wss_port: u16) -> Self {
        let user = nkeys::KeyPair::new_user();
        let claims = json!({"name": format!("bootstrap-{ENV}"), "sub": user.public_key()});
        let bundle = json!({
            "account_pub": "A".repeat(56),
            "bootstrap_user_jwt": token(&claims),
            "bootstrap_user_seed": user.seed().unwrap(),
            "nats_url": format!("wss://127.0.0.1:{wss_port}"),
        });
        let bundle = base64::engine::general_purpose::STANDARD.encode(bundle.to_string());
        Self {
            process: None,
            opa: opa.canonicalize().unwrap(),
            nats: nats.canonicalize().unwrap(),
            dir: dir.into(),
            api_key: format!("permit_test_{bundle}"),
            public_port: free_port(),
            health_port: free_port(),
            opa_port: free_port(),
            offline: false,
        }
    }

    fn start(&mut self) {
        let mut log = std::fs::OpenOptions::new();
        let log = log.create(true).append(true).open(self.dir.join("edge.log")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_edge-pdp"));
        for port in
            ["EDGE_QUERY_PORT", "EDGE_BUNDLE_PORT", "EDGE_NATS_CLIENT_PORT", "EDGE_NATS_MONITOR_PORT"]
        {
            command.env(port, free_port().to_string());
        }
        if self.offline {
            command.env("PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME", "true");
        }
        let process = command
            .arg("run")
            .env("PDP_API_KEY", &self.api_key)
            .env("EDGE_OPA_LISTENER_TOKEN", LISTENER_TOKEN)
            .env("EDGE_DATA_DIR", self.dir.join("data"))
            .env("EDGE_DB_PATH", self.dir.join("data/db"))
            .env("PDP_RUNTIME_DIR", self.dir.join("run"))
            .env("EDGE_OPA_BIN", &self.opa)
            .env("EDGE_NATS_BIN", &self.nats)
            .env("EDGE_PUBLIC_PORT", self.public_port.to_string())
            .env("EDGE_HEALTH_PORT", self.health_port.to_string())
            .env("EDGE_OPA_PORT", self.opa_port.to_string())
            .env("SSL_CERT_FILE", self.dir.join("hub/ca.pem"))
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        self.process = Some(Proc(process));
    }

    /// Ends the edge the way an orchestrator does.
    async fn stop(&mut self) {
        let mut process = self.process.take().unwrap();
        signal(process.0.id(), libc::SIGTERM);
        let end = Instant::now() + STEP;
        loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                return;
            }
            assert!(Instant::now() < end, "the edge does not stop");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("edge.log")).unwrap_or_default()
    }

    async fn detail(&self) -> Value {
        http(self.health_port, "GET", "/health/detail", &self.api_key, "")
            .await
            .map_or(Value::Null, |(_, body)| body)
    }

    async fn reads(&self, component: &str, status: &str) -> bool {
        let detail = self.detail().await;
        detail["components"]
            .as_array()
            .is_some_and(|all| all.iter().any(|c| c["name"] == component && c["status"] == status))
    }

    /// Waits for the state of the edge, by its name in the contract or by
    /// the one the health report writes (`serving_stale`, `ServingStale`).
    async fn until_state(&self, state: &str) {
        let plain = |name: &str| name.replace('_', "").to_lowercase();
        self.until(state, || async {
            self.detail().await["state"].as_str().is_some_and(|name| plain(name) == plain(state))
        })
        .await;
    }

    async fn is_open(&self) -> bool {
        TcpStream::connect(("127.0.0.1", self.public_port)).await.is_ok()
    }

    /// The decision and the policy revision that took it; `None` when the
    /// engine gives none.
    async fn decide(&self, user: &str) -> Option<(bool, u64)> {
        let input = json!({"input": {
            "user": {"key": user},
            "action": "read",
            "resource": {"type": "doc", "key": "1", "tenant": "t1"},
            "context": {"env_id": ENV},
        }});
        let path = "/v1/data/permit/check";
        let (status, body) =
            http(self.opa_port, "POST", path, LISTENER_TOKEN, &input.to_string()).await?;
        let result = &body["result"];
        (status == 200).then(|| {
            let allow = result["allow"].as_bool().expect("a decision");
            (allow, result["revision"].as_u64().unwrap())
        })
    }

    /// The answer of the public port, and whether it says that it is
    /// stale; `None` when the port does not answer.
    async fn allowed(&self, user: &str) -> Option<(bool, bool)> {
        let check = json!({
            "user": {"key": user},
            "action": "read",
            "resource": {"type": "doc", "key": "1", "tenant": "t1"},
        });
        let mut stream = TcpStream::connect(("127.0.0.1", self.public_port)).await.ok()?;
        let answer =
            exchange(&mut stream, "POST", "/allowed", &self.api_key, &check.to_string()).await?;
        let (head, body) = answer.split_once("\r\n\r\n")?;
        let body: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        let stale = head.to_lowercase().contains("x-permit-stale-seconds:");
        Some((body["allow"] == true, stale))
    }

    async fn until_decided(&self, user: &str, want: (bool, u64)) {
        let what = format!("{user} is decided {want:?}");
        self.until(&what, || async { self.decide(user).await == Some(want) }).await;
    }

    async fn until<F: std::future::Future<Output = bool>>(&self, what: &str, is: impl Fn() -> F) {
        let end = Instant::now() + STEP;
        while !is().await {
            if Instant::now() > end {
                let log = self.log();
                let tail = &log[log.len().saturating_sub(6000)..];
                panic!("not reached: {what}\n{}\n{tail}", self.detail().await);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The process id of the child that runs `program`.
    fn child(&self, program: &Path) -> u32 {
        let parent = self.process.as_ref().unwrap().0.id();
        let mut pids = Vec::new();
        for task in std::fs::read_dir(format!("/proc/{parent}/task")).unwrap() {
            let list = std::fs::read_to_string(task.unwrap().path().join("children"));
            pids.extend(list.unwrap_or_default().split_whitespace().map(str::to_string));
        }
        let primary_addr = format!("127.0.0.1:{}", self.opa_port);
        let child = pids.iter().find(|pid| {
            let exe_match =
                std::fs::read_link(format!("/proc/{pid}/exe")).is_ok_and(|exe| exe == program);
            if !exe_match {
                return false;
            }
            if program == self.opa.as_path() {
                std::fs::read(format!("/proc/{pid}/cmdline"))
                    .is_ok_and(|cmd| String::from_utf8_lossy(&cmd).contains(&primary_addr))
            } else {
                true
            }
        });
        child.expect("the child runs").parse().unwrap()
    }

    /// Whether the engine refuses a caller without its token on the
    /// decision route, and everybody on the one that shows its settings.
    async fn refuses_strangers(&self) -> bool {
        let decision = http(self.opa_port, "POST", "/v1/data/permit/check", "wrong", "{}").await;
        let settings = http(self.opa_port, "GET", "/v1/config", LISTENER_TOKEN, "").await;
        [decision, settings].iter().all(|answer| matches!(answer, Some((401, _))))
    }
}

fn signal(pid: u32, signal: i32) {
    // SAFETY: the pid is one of a process this test started.
    unsafe {
        libc::kill(i32::try_from(pid).unwrap(), signal);
    }
}

/// One HTTP exchange that ends the connection.
async fn exchange(
    stream: &mut TcpStream,
    method: &str,
    path: &str,
    bearer: &str,
    body: &str,
) -> Option<String> {
    let request = format!(
        "{method} {path} HTTP/1.0\r\nHost: localhost\r\nAuthorization: Bearer {bearer}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.ok()?;
    Some(answer)
}

async fn http(
    port: u16,
    method: &str,
    path: &str,
    bearer: &str,
    body: &str,
) -> Option<(u16, Value)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.ok()?;
    let answer = exchange(&mut stream, method, path, bearer, body).await?;
    let status = answer.split_whitespace().nth(1)?.parse().ok()?;
    let body = answer.split_once("\r\n\r\n")?.1;
    Some((status, serde_json::from_str(body).unwrap_or(Value::Null)))
}

fn binaries() -> Option<(PathBuf, PathBuf)> {
    let path = |name| std::env::var_os(name).map(PathBuf::from);
    let found = path("NEXUS_TEST_OPA_BIN").zip(path("NEXUS_TEST_NATS_BIN"));
    if found.is_none() {
        // Written past the capture of the test harness on purpose.
        let _ = writeln!(
            std::io::stderr(),
            "NOT RUN: NEXUS_TEST_OPA_BIN and NEXUS_TEST_NATS_BIN are not both set, \
             the test of the delivered policy proves nothing"
        );
    }
    found
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread")]
async fn the_edge_decides_by_the_policy_the_hub_delivers() {
    let Some((opa, nats)) = binaries() else { return };
    let dir = Dir(std::env::temp_dir().join(format!("nexus-real-policy-{}", std::process::id())));
    std::fs::create_dir(&dir.0).unwrap();
    let mut hub = Hub::start(&nats, &dir.0).await;
    let mut edge = Edge::new(&opa, &nats, &dir.0, hub.wss_port);
    let readers = json!({"reader": {"doc": ["read"]}});

    // Everything but a policy: the edge does not get ready.
    hub.put_schema("resource_types", &json!({"__tenant": {}, "doc": {}})).await;
    hub.put_schema("role_permissions", &readers).await;
    hub.assign("ann", true).await;
    edge.start();
    for component in ["hub_link", "wal_mirror", "kv_source", "nats_leaf"] {
        edge.until(component, || edge.reads(component, "up")).await;
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(edge.reads("policy_files_source", "down").await);
    assert!(edge.reads("opa", "down").await);
    assert!(!edge.is_open().await);
    assert_eq!(edge.decide("ann").await, None, "no policy, no decision");

    // The policy arrives.
    hub.put_policy(&policy(1)).await;
    edge.until("the edge serves", || edge.is_open()).await;
    edge.until_state("ready").await;
    edge.until_decided("ann", (true, 1)).await;
    assert_eq!(edge.decide("bob").await, Some((false, 1)));
    assert_eq!(edge.allowed("ann").await, Some((true, false)));
    assert_eq!(edge.allowed("bob").await, Some((false, false)));

    // Changes of the facts and of the policy data.
    hub.assign("ann", false).await;
    edge.until_decided("ann", (false, 1)).await;
    assert_eq!(edge.allowed("ann").await, Some((false, false)));
    hub.assign("cid", true).await;
    edge.until_decided("cid", (true, 1)).await;
    hub.put_schema("role_permissions", &json!({"reader": {"doc": ["list"]}})).await;
    edge.until_decided("cid", (false, 1)).await;
    hub.put_schema("role_permissions", &readers).await;
    edge.until_decided("cid", (true, 1)).await;

    // A new policy replaces the old one. A broken one does not, and the
    // edge says that it is behind.
    hub.put_policy(&policy(2)).await;
    edge.until_decided("cid", (true, 2)).await;
    hub.put_policy(&policy_bundle("package permit.check\n\nallow := := true\n")).await;
    edge.until_state("serving_stale").await;
    assert_eq!(edge.decide("cid").await, Some((true, 2)));

    // The engine dies while the newest policy is broken: it comes back
    // with the last good one, and it decides nothing before that.
    let engine = edge.child(&edge.opa);
    signal(engine, libc::SIGKILL);
    let killed = Instant::now();
    edge.until("the engine is reported down", || edge.reads("opa", "down")).await;
    assert_eq!(edge.allowed("ann").await.map(|(allow, _)| allow), Some(false));
    edge.until("the engine is back", || async {
        let decision = edge.decide("cid").await;
        assert!(matches!(decision, None | Some((true, 2))), "{decision:?}");
        decision.is_some()
    })
    .await;
    println!("the engine decided again after {:?}", killed.elapsed());
    assert_ne!(edge.child(&edge.opa), engine);
    edge.until("the engine is reported up", || edge.reads("opa", "up")).await;
    hub.put_policy(&policy(3)).await;
    edge.until_decided("cid", (true, 3)).await;
    edge.until_state("ready").await;

    // No credential in the arguments or the environment of a child.
    for program in [&edge.opa, &edge.nats] {
        let pid = edge.child(program);
        for file in ["cmdline", "environ"] {
            let text = std::fs::read(format!("/proc/{pid}/{file}")).unwrap();
            let text = String::from_utf8_lossy(&text);
            assert!(!text.contains("PDP_API_KEY") && !text.contains(&edge.api_key));
            assert!(!text.contains(LISTENER_TOKEN));
        }
    }
    assert!(edge.refuses_strangers().await);

    // Without the hub and without the opt-in, a restart is refused: the
    // process fails and nothing is ever allowed (CONTRACT section 7.3).
    edge.stop().await;
    hub.down();
    edge.start();
    let started = Instant::now();
    let status = loop {
        assert!(!edge.is_open().await, "the refused start opened the public port");
        assert_eq!(edge.allowed("cid").await, None);
        assert_eq!(edge.decide("cid").await, None);
        if let Some(status) = edge.process.as_mut().unwrap().0.try_wait().unwrap() {
            break status;
        }
        assert!(started.elapsed() < Duration::from_secs(60), "the refused start did not exit");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(status.code(), Some(1));
    edge.process = None;
    let log = edge.log();
    assert!(log.contains("the hub is unreachable, and offline serving is off"));
    assert!(log.contains("establish identity: the hub is unreachable"));

    // With the opt-in, a restart without the hub serves the volume.
    edge.offline = true;
    edge.start();
    edge.until("the edge serves its volume", || edge.is_open()).await;
    edge.until_state("serving_stale").await;
    assert_eq!(edge.decide("cid").await, Some((true, 3)));
    assert_eq!(edge.decide("ann").await, Some((false, 3)));
    assert_eq!(edge.allowed("cid").await, Some((true, true)));
    assert_eq!(edge.allowed("ann").await, Some((false, true)));

    // The hub returns with a change the edge has missed.
    hub.up().await;
    hub.assign("cid", false).await;
    edge.until_decided("cid", (false, 3)).await;
    edge.until_state("ready").await;
    edge.stop().await;

    let log = edge.log();
    assert!(!log.contains(LISTENER_TOKEN) && !log.contains(&edge.api_key));
}
