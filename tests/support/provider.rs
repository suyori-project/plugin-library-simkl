use std::{collections::HashMap, sync::Arc};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router as AxumRouter};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
type AllItemsLog = Arc<Mutex<Vec<(String, Option<String>)>>>;

#[derive(Clone)]
pub(super) struct MockSimklState {
    expected_client_id: String,
    expected_client_secret: String,
    expected_token: String,
    pub(super) all_items_requests: AllItemsLog,
    pub(super) add_to_list_payloads: Arc<Mutex<Vec<Value>>>,
    pub(super) ratings_payloads: Arc<Mutex<Vec<Value>>>,
    pub(super) remove_payloads: Arc<Mutex<Vec<Value>>>,
}

pub(super) async fn spawn_mock_simkl(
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
        .route("/users/settings", get(mock_user_settings))
        .route("/sync/ratings/remove", post(mock_remove_ratings))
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

async fn mock_remove_ratings(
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
            "deleted": { "shows": 1, "movies": 1 },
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

pub(super) fn write_temp_secret(name: &str, value: &str) -> (std::path::PathBuf, String) {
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
