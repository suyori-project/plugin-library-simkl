//! Run the actual service against a scriptable, loopback-only Simkl fixture.
//! Set SUYORI_TEST_IMAGE to exercise the built OCI image using rootless Podman.

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, Method, StatusCode, Uri},
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Default)]
struct Script {
    responses: VecDeque<(u16, Value)>,
    calls: Vec<Call>,
}

#[derive(Clone)]
pub struct Call {
    pub path: String,
    pub query: HashMap<String, String>,
    pub profile: &'static str,
    pub data: Value,
    pub timestamp: Instant,
}

async fn respond(
    State(script): State<Arc<Mutex<Script>>>,
    method: Method,
    uri: Uri,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let mut script = script.lock().expect("script");
    if uri.path() != "/oauth/token" {
        assert_eq!(
            headers
                .get("simkl-api-key")
                .expect("application identifier"),
            "fixture"
        );
        assert_eq!(query.get("app-name").map(String::as_str), Some("suyori"));
        assert!(query.contains_key("app-version"));
        assert!(!query.contains_key("access_token"));
    }
    let profile = match headers.get("authorization").and_then(|v| v.to_str().ok()) {
        Some("Bearer alice") => "a",
        Some("Bearer bob") => "b",
        None => "anonymous",
        _ => panic!("unknown test profile"),
    };
    let data = if method == Method::POST {
        serde_json::from_slice(&body).expect("POSTed JSON")
    } else {
        assert_eq!(method, Method::GET);
        Value::Null
    };
    let data = if uri.path() == "/oauth/token" {
        assert_eq!(data["grant_type"], "authorization_code");
        assert!(data["client_secret"] == "fixture-application");
        assert_eq!(data["client_id"], "fixture");
        Value::Null
    } else {
        data
    };
    script.calls.push(Call {
        path: uri.path().to_owned(),
        query,
        profile,
        data,
        timestamp: Instant::now(),
    });
    let (code, value) = script
        .responses
        .pop_front()
        .expect("unplanned Simkl API request");
    let mut headers = HeaderMap::new();
    if code == 429 {
        headers.insert("retry-after", "120".parse().expect("seconds"));
    }
    (
        StatusCode::from_u16(code).expect("fixture HTTP status"),
        headers,
        Json(value),
    )
}

struct Service {
    child: Child,
    container: Option<String>,
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Some(name) = &self.container {
            let _ = Command::new("podman")
                .args(["stop", "--time=2", name])
                .stdout(Stdio::null())
                .status();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub struct Wire {
    service: Option<Service>,
    script: Arc<Mutex<Script>>,
    endpoint: String,
    fixture: String,
    client: reqwest::Client,
}

impl Wire {
    pub async fn new() -> Self {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fixture port");
        let fixture = format!("http://{}", server.local_addr().expect("fixture address"));
        let script = Arc::new(Mutex::new(Script::default()));
        let app = Router::new().fallback(respond).with_state(script.clone());
        tokio::spawn(async move {
            axum::serve(server, app).await.expect("upstream fixture");
        });
        let mut wire = Wire {
            script,
            fixture,
            service: None,
            endpoint: String::new(),
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .build()
                .expect("test client"),
        };
        wire.restart().await;
        wire
    }

    pub async fn restart(&mut self) {
        drop(self.service.take());
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("loopback")
            .local_addr()
            .expect("service address");
        let name = format!("simkl-test-{}-{}", std::process::id(), addr.port());
        let app = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/application.txt"
        );
        let config = [
            (
                "SIMKL_OAUTH_AUTHORIZE_URL",
                format!("{}/oauth/authorize", self.fixture),
            ),
            ("SUYORI_LISTEN_ADDR", addr.to_string()),
            ("SIMKL_API_BASE", self.fixture.clone()),
            ("SIMKL_CLIENT_ID", "fixture".to_owned()),
        ];
        let (mut cmd, container) = if let Ok(image) = std::env::var("SUYORI_TEST_IMAGE") {
            let mut cmd = Command::new("podman");
            cmd.args([
                "run",
                "--rm",
                "--pull=never",
                "--read-only",
                "--cap-drop=all",
                "--security-opt=no-new-privileges",
                "--network=host",
                "--name",
                &name,
            ]);
            for (k, v) in config {
                cmd.arg("--env").arg(format!("{k}={v}"));
            }
            cmd.arg("--volume")
                .arg(format!("{app}:/run/simkl-client:ro"))
                .args(["--env", "SIMKL_CLIENT_SECRET_FILE=file:///run/simkl-client"]);
            cmd.arg(image);
            (cmd, Some(name))
        } else {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_suyori-plugin-library-simkl"));
            cmd.env_clear()
                .envs(config)
                .env("SIMKL_CLIENT_SECRET_FILE", format!("file://{app}"));
            (cmd, None)
        };
        let child = cmd.stdout(Stdio::null()).spawn().expect("start service");
        self.service = Some(Service { child, container });
        self.endpoint = format!("http://{addr}/suyori.plugin.v1");
        for _ in 0..150 {
            if let Ok(ready) = tokio::net::TcpStream::connect(addr).await {
                drop(ready);
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("service did not start");
    }

    pub fn queue(&self, code: u16, data: Value) {
        self.script
            .lock()
            .expect("script")
            .responses
            .push_back((code, data));
    }

    pub fn calls(&self) -> Vec<Call> {
        let mut state = self.script.lock().expect("script");
        assert!(
            state.responses.is_empty(),
            "an expected HTTP request was skipped"
        );
        std::mem::take(&mut state.calls)
    }

    pub async fn rpc(&self, name: &str, data: Value) -> Value {
        let service = if matches!(name, "HealthCheck" | "GetManifest" | "GetRateLimitStatus") {
            "PluginService"
        } else {
            "LibraryPluginService"
        };
        let response = self
            .client
            .post(format!("{}.{service}/{name}", self.endpoint))
            .header("connect-protocol-version", "1")
            .json(&data)
            .send()
            .await
            .expect("wire response");
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            assert_eq!(
                response
                    .headers()
                    .get("retry-after")
                    .expect("retry metadata"),
                "120"
            );
        }
        let out: Value = response.json().await.expect("Connect JSON");
        assert_eq!(
            status.is_success(),
            out.get("code").is_none(),
            "Connect status and error code"
        );
        out
    }

    pub async fn library(&self, name: &str, mut data: Value) -> Value {
        data["auth"] = json!({"accessToken":"alice"});
        self.rpc(name, data).await
    }

    pub async fn delta(&self, domain: &str, cursor: &str, page: &str) -> Value {
        self.library(
            "ListRemoteDelta",
            json!({"domain":domain,"sinceCursor":cursor,"pageToken":page}),
        )
        .await
    }
}
