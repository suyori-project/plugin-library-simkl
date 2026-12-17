//! Integration tests for `suyori-plugin-library-simkl` against a loopback mock Simkl API server.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router as AxumRouter};
use http::Uri;
use serde_json::{Value, json};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{ConnectRpcService, ErrorCode, Protocol};
use suyori_contracts::suyori::common::v1::{ExternalId, MediaDomain, WatchStatus};
use suyori_contracts::suyori::plugin::v1::{
    DeleteRemoteEntriesRequest, ExchangeTrackerOAuthRequest, GetActivityWatermarkRequest,
    GetLibraryCapabilitiesRequest, GetRateLimitStatusRequest, LibraryPluginServiceClient,
    ListRemoteDeltaRequest, ListRemoteEntriesRequest, PluginServiceClient,
    RefreshTrackerOAuthRequest, RemoteLibraryEntry, StartTrackerOAuthRequest, TrackerAuthContext,
    UpsertRemoteEntriesRequest,
};
use suyori_plugin_library_simkl::{SimklConfig, build_router};
use suyori_plugin_sdk::conformance::assert_plugin_conformance;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use url::Url;

type AllItemsLog = Arc<Mutex<Vec<(String, Option<String>)>>>;

#[derive(Clone)]
struct MockSimklState {
    expected_client_id: String,
    expected_client_secret: String,
    expected_token: String,
    all_items_requests: AllItemsLog,
    add_to_list_payloads: Arc<Mutex<Vec<Value>>>,
    ratings_payloads: Arc<Mutex<Vec<Value>>>,
    remove_payloads: Arc<Mutex<Vec<Value>>>,
}

async fn spawn_mock_simkl(
    expected_client_id: &str,
    expected_client_secret: &str,
    expected_token: &str,
) -> (String, MockSimklState, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback mock Simkl");
    let addr = listener.local_addr().expect("read local addr");
    let base_url = format!("http://{addr}");

    let state = MockSimklState {
        expected_client_id: expected_client_id.to_owned(),
        expected_client_secret: expected_client_secret.to_owned(),
        expected_token: expected_token.to_owned(),
        all_items_requests: Arc::new(Mutex::new(Vec::new())),
        add_to_list_payloads: Arc::new(Mutex::new(Vec::new())),
        ratings_payloads: Arc::new(Mutex::new(Vec::new())),
        remove_payloads: Arc::new(Mutex::new(Vec::new())),
    };

    let app = AxumRouter::new()
        .route("/sync/activities", get(mock_activities))
        .route("/sync/all-items/{kind}", get(mock_all_items))
        .route("/sync/add-to-list", post(mock_add_to_list))
        .route("/sync/ratings", post(mock_ratings))
        .route("/sync/history/remove", post(mock_history_remove))
        .route("/oauth/token", post(mock_oauth_token))
        .route("/users/settings", post(mock_user_settings))
        .with_state(state.clone());

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    (base_url, state, handle)
}

fn rate_limit_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-ratelimit-limit", HeaderValue::from_static("100"));
    headers.insert("x-ratelimit-remaining", HeaderValue::from_static("88"));
    headers.insert("x-ratelimit-reset", HeaderValue::from_static("1800001200"));
    headers
}

fn check_simkl_auth(state: &MockSimklState, headers: &HeaderMap) -> bool {
    let api_key = headers
        .get("simkl-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    api_key == state.expected_client_id && auth == format!("Bearer {}", state.expected_token)
}

async fn mock_activities(
    State(state): State<MockSimklState>,
    headers: HeaderMap,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let resp_headers = rate_limit_headers();
    if !check_simkl_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            resp_headers,
            Json(json!({ "error": "unauthorized" })),
        );
    }

    (
        StatusCode::OK,
        resp_headers,
        Json(json!({
            "all": "2025-05-03T10:00:00Z",
            "anime": {
                "all": "2025-05-01T12:00:00Z",
                "watching": "2025-05-01T12:00:00Z"
            },
            "tv_shows": {
                "all": "2025-05-02T15:30:00Z",
                "completed": "2025-05-02T15:30:00Z"
            },
            "movies": {
                "all": "2025-05-03T10:00:00Z",
                "rated_at": "2025-05-03T10:00:00Z"
            }
        })),
    )
}

async fn mock_all_items(
    State(state): State<MockSimklState>,
    Path(kind): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let resp_headers = rate_limit_headers();
    if !check_simkl_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            resp_headers,
            Json(json!({ "error": "unauthorized" })),
        );
    }

    let date_from = query.get("date_from").cloned();
    state
        .all_items_requests
        .lock()
        .await
        .push((kind.clone(), date_from.clone()));

    let body = match kind.as_str() {
        "anime" => {
            if date_from.is_some() {
                json!({
                    "anime": [
                        {
                            "last_watched_at": "2025-05-01T12:00:00Z",
                            "user_rating": 9,
                            "status": "hold",
                            "watched_episodes_count": 14,
                            "show": {
                                "title": "Frieren",
                                "ids": { "simkl": 1951841, "mal": "52991" }
                            }
                        }
                    ]
                })
            } else {
                json!({
                    "anime": [
                        {
                            "last_watched_at": "2025-05-01T12:00:00Z",
                            "user_rating": 9,
                            "status": "hold",
                            "watched_episodes_count": 14,
                            "show": {
                                "title": "Frieren",
                                "ids": { "simkl": 1951841, "mal": "52991" }
                            }
                        },
                        {
                            "added_to_watchlist_at": "2025-04-01T08:00:00Z",
                            "status": "plantowatch",
                            "watched_episodes_count": 0,
                            "show": {
                                "title": "Monster",
                                "ids": { "simkl": 38481, "mal": "19" }
                            }
                        }
                    ],
                    // Deliberately populate other arrays to prove strict domain isolation.
                    "shows": [
                        {
                            "status": "watching",
                            "show": { "ids": { "simkl": 999999 } }
                        }
                    ]
                })
            }
        }
        "shows" => json!({
            "shows": [
                {
                    "last_watched_at": "2025-05-02T15:30:00Z",
                    "user_rating": 8,
                    "status": "watching",
                    "watched_episodes_count": 6,
                    "show": {
                        "title": "Severance",
                        "ids": { "simkl": 1495760, "imdb": "tt11280740", "tmdb": "95396" }
                    }
                }
            ]
        }),
        "movies" => json!({
            "movies": [
                {
                    "last_watched_at": "2025-05-03T10:00:00Z",
                    "user_rating": 10,
                    "status": "completed",
                    "movie": {
                        "title": "Arrival",
                        "ids": { "simkl": 540162, "imdb": "tt2543164", "tmdb": "329865" }
                    }
                }
            ]
        }),
        _ => {
            return (
                StatusCode::NOT_FOUND,
                resp_headers,
                Json(json!({ "error": "unknown domain" })),
            );
        }
    };

    (StatusCode::OK, resp_headers, Json(body))
}

async fn mock_add_to_list(
    State(state): State<MockSimklState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let resp_headers = rate_limit_headers();
    if !check_simkl_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            resp_headers,
            Json(json!({ "error": "unauthorized" })),
        );
    }

    state.add_to_list_payloads.lock().await.push(body);
    (
        StatusCode::OK,
        resp_headers,
        Json(json!({
            "added": { "shows": 1, "movies": 1 },
            "not_found": { "shows": [], "movies": [] }
        })),
    )
}

async fn mock_ratings(
    State(state): State<MockSimklState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let resp_headers = rate_limit_headers();
    if !check_simkl_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            resp_headers,
            Json(json!({ "error": "unauthorized" })),
        );
    }

    state.ratings_payloads.lock().await.push(body);
    (
        StatusCode::OK,
        resp_headers,
        Json(json!({
            "added": { "shows": 1, "movies": 1 },
            "not_found": { "shows": [], "movies": [] }
        })),
    )
}

async fn mock_history_remove(
    State(state): State<MockSimklState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let resp_headers = rate_limit_headers();
    if !check_simkl_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            resp_headers,
            Json(json!({ "error": "unauthorized" })),
        );
    }

    state.remove_payloads.lock().await.push(body);
    (
        StatusCode::OK,
        resp_headers,
        Json(json!({
            "deleted": { "shows": 1, "movies": 1 },
            "not_found": { "shows": [], "movies": [] }
        })),
    )
}

async fn mock_oauth_token(
    State(state): State<MockSimklState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if body.get("client_id").and_then(Value::as_str) != Some(state.expected_client_id.as_str())
        || body.get("client_secret").and_then(Value::as_str)
            != Some(state.expected_client_secret.as_str())
        || body.get("code").and_then(Value::as_str) != Some("simkl-auth-code")
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid_grant" })),
        );
    }

    (
        StatusCode::OK,
        Json(json!({
            "access_token": state.expected_token,
            "token_type": "bearer",
            "scope": "public"
        })),
    )
}

async fn mock_user_settings(
    State(state): State<MockSimklState>,
    headers: HeaderMap,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let resp_headers = rate_limit_headers();
    if !check_simkl_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            resp_headers,
            Json(json!({ "error": "unauthorized" })),
        );
    }

    (
        StatusCode::OK,
        resp_headers,
        Json(json!({
            "user": { "name": "simkl_tester" },
            "account": { "id": 778899 }
        })),
    )
}

fn write_temp_secret(name: &str, value: &str) -> (std::path::PathBuf, String) {
    let dir = std::env::temp_dir().join(format!(
        "suyori-lib-simkl-test-{}-{name}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let path = dir.join("secret");
    std::fs::write(&path, format!("{value}\n")).expect("write temp secret");
    let uri = format!("file://{}", path.display());
    (dir, uri)
}

#[tokio::test]
async fn plugin_conformance_passes_against_mock_simkl() {
    let (base_url, _state, handle) =
        spawn_mock_simkl("simkl-cid", "simkl-secret-val", "simkl-token-ok").await;
    let config = SimklConfig::default()
        .with_api_base(base_url)
        .with_client_id("simkl-cid");

    assert_plugin_conformance(build_router(config))
        .await
        .expect("plugin conformance must pass");

    handle.abort();
}

#[tokio::test]
async fn simkl_three_domain_separation_watermark_pull_delta_upsert_delete_and_oauth() {
    let (base_url, state, handle) =
        spawn_mock_simkl("simkl-cid", "simkl-secret-val", "simkl-token-ok").await;
    let (dir, secret_uri) = write_temp_secret("oauth", "simkl-secret-val");

    let config = SimklConfig::default()
        .with_api_base(&base_url)
        .with_oauth_authorize_url(format!("{base_url}/oauth/authorize"))
        .with_client_id("simkl-cid")
        .with_client_secret_file(&secret_uri)
        .expect("read simkl oauth secret");

    // Verify SecretString redaction in Debug output.
    assert!(!format!("{config:?}").contains("simkl-secret-val"));

    let router = build_router(config);
    let svc = ConnectRpcService::new(router);
    let base_uri: Uri = "http://localhost".parse().expect("valid synthetic URI");
    let client_cfg = ClientConfig::new(base_uri).with_protocol(Protocol::Connect);

    let lib_client =
        LibraryPluginServiceClient::new(ServiceTransport::new(svc.clone()), client_cfg.clone());
    let plugin_client = PluginServiceClient::new(ServiceTransport::new(svc), client_cfg);

    // 1. Capabilities: 3 domains, 5 statuses (explicitly omits REWATCHING)
    let caps = lib_client
        .get_library_capabilities(GetLibraryCapabilitiesRequest::default())
        .await
        .expect("capabilities")
        .into_view()
        .to_owned_message()
        .capabilities
        .into_option()
        .expect("capabilities present");
    assert_eq!(
        caps.supported_domains,
        vec![
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
        ]
    );
    assert_eq!(caps.supported_statuses.len(), 5);
    assert!(
        !caps
            .supported_statuses
            .contains(&EnumValue::from(WatchStatus::WATCH_STATUS_REWATCHING))
    );
    assert!(
        caps.supported_statuses
            .contains(&EnumValue::from(WatchStatus::WATCH_STATUS_PAUSED))
    );
    assert!(caps.supports_pull);
    assert!(caps.supports_push);
    assert!(caps.supports_delete);
    assert!(caps.supports_activity_watermark);
    assert!(caps.supports_delta_cursor);
    assert!(caps.supports_oauth_linking);
    assert_eq!(caps.score_max, 10);
    assert!((caps.score_step - 1.0).abs() < f32::EPSILON);

    let auth = TrackerAuthContext {
        account_handle: "simkl_tester".into(),
        access_token: "simkl-token-ok".into(),
        ..Default::default()
    };

    // 2. Domain-scoped activity watermarks
    let wm_anime = lib_client
        .get_activity_watermark(GetActivityWatermarkRequest {
            auth: MessageField::some(auth.clone()),
            domains: vec![EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME)],
            ..Default::default()
        })
        .await
        .expect("anime watermark")
        .into_view()
        .to_owned_message();
    assert_eq!(wm_anime.watermark, "2025-05-01T12:00:00Z");

    let wm_show = lib_client
        .get_activity_watermark(GetActivityWatermarkRequest {
            auth: MessageField::some(auth.clone()),
            domains: vec![EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW)],
            ..Default::default()
        })
        .await
        .expect("show watermark")
        .into_view()
        .to_owned_message();
    assert_eq!(wm_show.watermark, "2025-05-02T15:30:00Z");

    let wm_movie = lib_client
        .get_activity_watermark(GetActivityWatermarkRequest {
            auth: MessageField::some(auth.clone()),
            domains: vec![EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE)],
            ..Default::default()
        })
        .await
        .expect("movie watermark")
        .into_view()
        .to_owned_message();
    assert_eq!(wm_movie.watermark, "2025-05-03T10:00:00Z");

    // 3. Strict 3-domain pull separation (/sync/all-items/{anime,shows,movies})
    let anime_resp = lib_client
        .list_remote_entries(ListRemoteEntriesRequest {
            auth: MessageField::some(auth.clone()),
            domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
            ..Default::default()
        })
        .await
        .expect("list anime")
        .into_view()
        .to_owned_message();
    assert_eq!(anime_resp.entries.len(), 2);
    assert_eq!(
        anime_resp.entries[0].status,
        EnumValue::from(WatchStatus::WATCH_STATUS_PAUSED)
    );
    assert_eq!(anime_resp.entries[0].score_normalized, Some(90));
    assert_eq!(
        anime_resp.entries[0]
            .external_id
            .as_option()
            .expect("ext")
            .domain,
        EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME)
    );

    let show_resp = lib_client
        .list_remote_entries(ListRemoteEntriesRequest {
            auth: MessageField::some(auth.clone()),
            domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW),
            ..Default::default()
        })
        .await
        .expect("list shows")
        .into_view()
        .to_owned_message();
    assert_eq!(show_resp.entries.len(), 1);
    assert_eq!(show_resp.entries[0].score_normalized, Some(80));
    assert_eq!(
        show_resp.entries[0]
            .external_id
            .as_option()
            .expect("ext")
            .domain,
        EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW)
    );

    let movie_resp = lib_client
        .list_remote_entries(ListRemoteEntriesRequest {
            auth: MessageField::some(auth.clone()),
            domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
            ..Default::default()
        })
        .await
        .expect("list movies")
        .into_view()
        .to_owned_message();
    assert_eq!(movie_resp.entries.len(), 1);
    assert_eq!(
        movie_resp.entries[0].status,
        EnumValue::from(WatchStatus::WATCH_STATUS_COMPLETED)
    );
    assert_eq!(movie_resp.entries[0].score_normalized, Some(100));

    // Unspecified domain must be rejected
    let bad_domain_err = lib_client
        .list_remote_entries(ListRemoteEntriesRequest {
            auth: MessageField::some(auth.clone()),
            domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_UNSPECIFIED),
            ..Default::default()
        })
        .await
        .expect_err("unspecified domain must fail");
    assert_eq!(bad_domain_err.code, ErrorCode::InvalidArgument);

    // 4. Delta sync passes date_from query parameter
    let delta = lib_client
        .list_remote_delta(ListRemoteDeltaRequest {
            auth: MessageField::some(auth.clone()),
            domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
            since_cursor: "2025-04-15T00:00:00Z".into(),
            ..Default::default()
        })
        .await
        .expect("delta")
        .into_view()
        .to_owned_message();
    assert_eq!(delta.upserted.len(), 1);
    assert_eq!(delta.next_cursor, "2025-05-01T12:00:00Z");

    let recorded_pulls = state.all_items_requests.lock().await;
    assert_eq!(
        *recorded_pulls,
        vec![
            ("anime".to_owned(), None),
            ("shows".to_owned(), None),
            ("movies".to_owned(), None),
            ("anime".to_owned(), Some("2025-04-15T00:00:00Z".to_owned())),
        ]
    );
    drop(recorded_pulls);

    // 5. Upsert pushes /sync/add-to-list + /sync/ratings and rejects unsupported REWATCHING
    let upsert = lib_client
        .upsert_remote_entries(UpsertRemoteEntriesRequest {
            auth: MessageField::some(auth.clone()),
            entries: vec![
                RemoteLibraryEntry {
                    external_id: MessageField::some(ExternalId {
                        provider: "simkl".into(),
                        domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
                        value: "1951841".into(),
                        confidence: 1.0,
                        source_plugin_id: "library_simkl".into(),
                        ..Default::default()
                    }),
                    status: EnumValue::from(WatchStatus::WATCH_STATUS_PAUSED),
                    score_normalized: Some(85),
                    ..Default::default()
                },
                RemoteLibraryEntry {
                    external_id: MessageField::some(ExternalId {
                        provider: "simkl".into(),
                        domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
                        value: "540162".into(),
                        confidence: 1.0,
                        source_plugin_id: "library_simkl".into(),
                        ..Default::default()
                    }),
                    status: EnumValue::from(WatchStatus::WATCH_STATUS_COMPLETED),
                    score_normalized: Some(90),
                    ..Default::default()
                },
                RemoteLibraryEntry {
                    external_id: MessageField::some(ExternalId {
                        provider: "simkl".into(),
                        domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW),
                        value: "1495760".into(),
                        confidence: 1.0,
                        source_plugin_id: "library_simkl".into(),
                        ..Default::default()
                    }),
                    status: EnumValue::from(WatchStatus::WATCH_STATUS_REWATCHING),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await
        .expect("upsert")
        .into_view()
        .to_owned_message();
    assert_eq!(upsert.saved.len(), 2);
    assert_eq!(upsert.failed_external_ids, vec!["1495760".to_owned()]);

    let add_payloads = state.add_to_list_payloads.lock().await;
    assert_eq!(add_payloads.len(), 1);
    assert_eq!(add_payloads[0]["shows"][0]["to"], "hold");
    assert_eq!(add_payloads[0]["shows"][0]["ids"]["simkl"], 1951841);
    assert_eq!(add_payloads[0]["movies"][0]["to"], "completed");
    assert_eq!(add_payloads[0]["movies"][0]["ids"]["simkl"], 540162);
    drop(add_payloads);

    let rating_payloads = state.ratings_payloads.lock().await;
    assert_eq!(rating_payloads.len(), 1);
    assert_eq!(rating_payloads[0]["shows"][0]["rating"], 9);
    assert_eq!(rating_payloads[0]["movies"][0]["rating"], 9);
    drop(rating_payloads);

    // 6. Delete hits /sync/history/remove
    let deleted = lib_client
        .delete_remote_entries(DeleteRemoteEntriesRequest {
            auth: MessageField::some(auth),
            external_ids: vec![
                ExternalId {
                    provider: "simkl".into(),
                    domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
                    value: "1951841".into(),
                    confidence: 1.0,
                    source_plugin_id: "library_simkl".into(),
                    ..Default::default()
                },
                ExternalId {
                    provider: "simkl".into(),
                    domain: EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
                    value: "540162".into(),
                    confidence: 1.0,
                    source_plugin_id: "library_simkl".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await
        .expect("delete")
        .into_view()
        .to_owned_message();
    assert_eq!(
        deleted.deleted_external_ids,
        vec!["1951841".to_owned(), "540162".to_owned()]
    );
    assert_eq!(state.remove_payloads.lock().await.len(), 1);

    // 7. OAuth start, exchange, and refresh (unimplemented)
    let start_oauth = lib_client
        .start_tracker_o_auth(StartTrackerOAuthRequest {
            redirect_uri: "https://suyori.example.invalid/oauth/simkl".into(),
            state: "simkl-state-1".into(),
            ..Default::default()
        })
        .await
        .expect("start oauth")
        .into_view()
        .to_owned_message();
    let parsed = Url::parse(&start_oauth.authorization_url).expect("valid url");
    let q: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
    assert_eq!(q.get("client_id").map(String::as_str), Some("simkl-cid"));
    assert_eq!(q.get("response_type").map(String::as_str), Some("code"));
    assert_eq!(q.get("state").map(String::as_str), Some("simkl-state-1"));

    let exchange = lib_client
        .exchange_tracker_o_auth(ExchangeTrackerOAuthRequest {
            code: "simkl-auth-code".into(),
            redirect_uri: "https://suyori.example.invalid/oauth/simkl".into(),
            ..Default::default()
        })
        .await
        .expect("exchange oauth")
        .into_view()
        .to_owned_message();
    let exchanged_auth = exchange.auth.into_option().expect("auth");
    assert_eq!(exchanged_auth.access_token, "simkl-token-ok");
    assert_eq!(exchanged_auth.account_handle, "simkl_tester");

    let refresh_err = lib_client
        .refresh_tracker_o_auth(RefreshTrackerOAuthRequest {
            refresh_token: "unused".into(),
            ..Default::default()
        })
        .await
        .expect_err("Simkl refresh is unimplemented");
    assert_eq!(refresh_err.code, ErrorCode::Unimplemented);

    // 8. Rate-limit bucket reported via PluginService
    let limits = plugin_client
        .get_rate_limit_status(GetRateLimitStatusRequest::default())
        .await
        .expect("rate limits")
        .into_view()
        .to_owned_message();
    assert_eq!(limits.buckets.len(), 1);
    assert_eq!(limits.buckets[0].bucket_name, "simkl_api");
    assert_eq!(limits.buckets[0].limit, 100);
    assert_eq!(limits.buckets[0].remaining, 88);

    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
