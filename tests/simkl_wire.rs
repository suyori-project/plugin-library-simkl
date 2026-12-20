//! Exercise actual Connect requests across process and provider boundaries.
#[path = "support/wire.rs"]
mod wire;

use serde_json::{Value, json};
use std::time::Duration;
use wire::Wire;

const SHOW: &str = "MEDIA_DOMAIN_SHOW";
const ANIME: &str = "MEDIA_DOMAIN_ANIME";
const MOVIE: &str = "MEDIA_DOMAIN_MOVIE";
const CURSOR: &str = "2026-05-14T06:49:56Z";
const OLD: &str = "2026-04-01T00:00:00Z";

fn activities() -> Value {
    serde_json::from_str(include_str!("fixtures/activities.json")).expect("activity example")
}
fn shows() -> Value {
    serde_json::from_str(include_str!("fixtures/shows.json")).expect("show example")
}
fn external(domain: &str, id: u32) -> Value {
    json!({"provider":"simkl","domain":domain,"value":id.to_string()})
}
fn accepted() -> Value {
    json!({"added":{"shows":1,"movies":0},"not_found":{"shows":[],"movies":[],"episodes":[]}})
}
fn deleted() -> Value {
    json!({"deleted":{"shows":1,"movies":0},"not_found":{"shows":[],"movies":[]}})
}

#[tokio::test]
async fn service_reports_actual_gateway_state_and_recovers() {
    let w = Wire::new().await;
    assert_eq!(
        w.rpc("GetManifest", json!({})).await["manifest"]["id"],
        "library_simkl"
    );
    assert_eq!(
        w.rpc("GetLibraryCapabilities", json!({})).await["capabilities"]["supportsEpisodeGranularity"],
        true
    );
    for (code, expected) in [
        (401, "HEALTH_STATE_HEALTHY"),
        (503, "HEALTH_STATE_UNHEALTHY"),
        (429, "HEALTH_STATE_DEGRADED"),
        (401, "HEALTH_STATE_HEALTHY"),
    ] {
        w.queue(code, json!({}));
        assert_eq!(w.rpc("HealthCheck", json!({})).await["state"], expected);
        assert_eq!(w.calls()[0].profile, "anonymous");
    }
    let actual: Value = serde_json::from_str(include_str!("fixtures/client-id-failed.json"))
        .expect("captured response");
    for (status, error) in [
        (401, "unauthenticated"),
        (403, "permission_denied"),
        (412, "failed_precondition"),
        (429, "resource_exhausted"),
        (503, "unavailable"),
    ] {
        w.queue(status, actual.clone());
        let result = w.delta(SHOW, OLD, "").await;
        assert_eq!(result["code"], error);
        assert!(result.get("nextCursor").is_none());
        if status == 429 {
            let limits = w.rpc("GetRateLimitStatus", json!({})).await;
            assert!(limits["buckets"][0]["resetAt"].is_string());
        }
        assert_eq!(w.calls()[0].profile, "a");
    }
    w.queue(200, activities());
    assert_eq!(w.delta(SHOW, CURSOR, "").await["nextCursor"], CURSOR);
    assert_eq!(w.calls().len(), 1);
}

#[tokio::test]
async fn published_shapes_preserve_episode_coordinates_and_profiles() {
    let w = Wire::new().await;
    for (domain, payload, id, route) in [
        (SHOW, shows(), "2090", "shows"),
        (
            ANIME,
            serde_json::from_str(include_str!("fixtures/anime.json")).expect("anime example"),
            "37089",
            "anime",
        ),
        (
            MOVIE,
            serde_json::from_str(include_str!("fixtures/movies.json")).expect("movie example"),
            "53434",
            "movies",
        ),
    ] {
        w.queue(200, activities());
        w.queue(200, payload);
        let response = w
            .rpc(
                "ListRemoteEntries",
                json!({"domain":domain,"auth":{"accessToken":"bob"}}),
            )
            .await;
        let item = &response["entries"][0];
        assert_eq!(item["externalId"]["domain"], domain);
        assert_eq!(item["externalId"]["value"], id);
        let calls = w.calls();
        assert!(calls.iter().all(|call| call.profile == "b"));
        assert_eq!(calls[1].path, format!("/sync/all-items/{route}"));
        if domain == SHOW {
            assert_eq!(item["progressCount"], 176);
            assert_eq!(item["watchedEpisodes"][0]["seasonNumber"], 1);
            assert_eq!(item["watchedEpisodes"][1]["episodeNumber"], 3);
            assert_eq!(calls[1].query["include_all_episodes"], "original");
        }
        if domain == MOVIE {
            assert_eq!(item["progressCount"], 1)
        }
    }
}

#[tokio::test]
async fn removal_uses_a_complete_stable_snapshot_even_after_restart() {
    let mut w = Wire::new().await;
    let items: Vec<_> = (100..351)
        .map(|id| json!({"show":{"ids":{"simkl":id}},"status":"watching"}))
        .collect();
    w.queue(200, activities());
    w.queue(200, json!({"shows":items}));
    let first = w.delta(SHOW, OLD, "").await;
    assert_eq!(first["isFullSnapshot"], true);
    assert!(first.get("nextCursor").is_none());
    assert_eq!(first["upserted"].as_array().expect("rows").len(), 250);
    assert!(!w.calls()[1].query.contains_key("date_from"));
    let page = first["nextPageToken"].as_str().expect("continuation");
    w.restart().await;
    w.queue(200, activities());
    w.queue(200, json!({"shows":items}));
    let last = w.delta(SHOW, OLD, page).await;
    assert_eq!(last["isFullSnapshot"], true);
    assert_eq!(last["nextCursor"], CURSOR);
    assert_eq!(last["upserted"][0]["externalId"]["value"], "350");
    assert!(last.get("nextPageToken").is_none());

    let mut changed = activities();
    changed["tv_shows"]["all"] = json!("2026-06-01T00:00:01Z");
    w.queue(200, changed);
    w.queue(200, json!({"shows":items}));
    assert_eq!(w.delta(SHOW, OLD, page).await["code"], "aborted");
    for broken in [
        json!({"shows":null}),
        json!({"shows":[{"status":"watching"}]}),
        json!({"error":"failed"}),
        json!({"anime":[]}),
    ] {
        w.queue(200, activities());
        w.queue(200, broken);
        let result = w.delta(SHOW, OLD, "").await;
        assert_eq!(result["code"], "unavailable");
        assert!(result.get("nextCursor").is_none());
    }
    w.queue(200, activities());
    w.queue(200, json!({}));
    let empty = w.delta(SHOW, OLD, "").await;
    assert_eq!(empty["isFullSnapshot"], true);
    assert_eq!(empty["nextCursor"], CURSOR);
    assert!(empty.get("upserted").is_none());
    w.calls();
}

#[tokio::test]
async fn rating_removal_is_separate_from_watchlist_updates() {
    let w = Wire::new().await;
    let mut activity = activities();
    activity["tv_shows"]["rated_at"] = json!("2026-06-01T09:30:00Z");
    w.queue(200, activity);
    let mut old = shows();
    old["shows"][0]["user_rating"] = json!(7);
    w.queue(200, old);
    w.queue(200, shows());
    let result = w.delta(SHOW, CURSOR, "").await;
    assert_eq!(result["upserted"].as_array().expect("rows").len(), 1);
    assert!(result["upserted"][0].get("scoreNormalized").is_none());
    assert_eq!(result["nextCursor"], "2026-06-01T09:30:00Z");
    assert!(result.get("isFullSnapshot").is_none());
    let calls = w.calls();
    assert_eq!(calls[2].path, "/sync/ratings/shows");
    assert_eq!(calls[2].query["date_from"], CURSOR);
}

#[tokio::test]
async fn large_lists_split_by_status_and_abort_on_any_partial_failure() {
    let w = Wire::new().await;
    for failure in [true, false] {
        w.queue(200, activities());
        w.queue(400, json!({"error":"max_items"}));
        w.queue(200, json!({}));
        w.queue(
            200,
            serde_json::from_str(include_str!("fixtures/movies.json")).expect("movie example"),
        );
        w.queue(if failure { 503 } else { 200 }, json!({}));
        if !failure {
            w.queue(200, activities())
        }
        let result = w.delta(MOVIE, OLD, "").await;
        if failure {
            assert_eq!(result["code"], "unavailable");
            assert!(result.get("nextCursor").is_none());
        } else {
            assert_eq!(result["isFullSnapshot"], true);
            assert_eq!(result["upserted"][0]["externalId"]["value"], "53434");
        }
        let calls = w.calls();
        assert_eq!(calls[2].path, "/sync/all-items/movies/plantowatch");
        assert_eq!(calls[4].path, "/sync/all-items/movies/dropped");
    }
}

#[tokio::test]
async fn exact_history_is_paced_deduplicated_and_not_overwritten_by_list_calls() {
    let w = Wire::new().await;
    w.queue(
        201,
        serde_json::from_str(include_str!("fixtures/history.json")).expect("history example"),
    );
    let response=w.library("UpsertRemoteEntries",json!({"entries":[
        {"externalId":external(SHOW,2090),"watchedEpisodes":[{"seasonNumber":2,"episodeNumber":9},{"seasonNumber":1,"episodeNumber":3},{"seasonNumber":2,"episodeNumber":9}],"status":"WATCH_STATUS_COMPLETED"},
        {"externalId":external(ANIME,12),"progressCount":2,"status":"WATCH_STATUS_PAUSED","scoreNormalized":85},
        {"externalId":external(MOVIE,4),"status":"WATCH_STATUS_PAUSED"},
        {"externalId":external(MOVIE,5),"status":"WATCH_STATUS_WATCHING"},
        {"externalId":external(SHOW,6),"progressCount":4},
    ]})).await;
    assert_eq!(response["saved"][0]["status"], "WATCH_STATUS_WATCHING");
    assert_eq!(response["failedExternalIds"], json!(["4", "5", "6"]));
    let calls = w.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].path, "/sync/history");
    assert!(!calls[0].query.contains_key("allow_rewatch"));
    assert_eq!(
        calls[0].data["shows"][0]["seasons"],
        json!([{"number":1,"episodes":[{"number":3}]},{"number":2,"episodes":[{"number":9}]}])
    );
    assert_eq!(
        calls[0].data["shows"][1]["seasons"],
        json!([{"number":1,"episodes":[{"number":1},{"number":2}]}])
    );
    assert_eq!(calls[0].data["shows"][1]["status"], "hold");
    assert_eq!(calls[0].data["shows"][1]["rating"], 9);
}

#[tokio::test]
async fn partial_mutations_are_scoped_and_deletes_clear_ratings_first() {
    let w = Wire::new().await;
    let mut partial = accepted();
    partial["not_found"]["episodes"] =
        json!([{"ids":{"simkl":5},"seasons":[{"number":1,"episodes":[{"number":99}]}]}]);
    w.queue(201, partial);
    w.queue(201, accepted());
    let result=w.library("UpsertRemoteEntries",json!({"entries":[
        {"externalId":external(SHOW,5),"watchedEpisodes":[{"seasonNumber":1,"episodeNumber":99}]},
        {"externalId":external(MOVIE,5),"status":"WATCH_STATUS_PLAN_TO_WATCH"}
    ]})).await;
    assert_eq!(result["failedExternalIds"], json!(["5"]));
    assert_eq!(result["saved"][0]["externalId"]["domain"], MOVIE);
    let calls = w.calls();
    assert!(calls[1].timestamp.duration_since(calls[0].timestamp) >= Duration::from_millis(920));
    w.queue(201, deleted());
    let mut missing = deleted();
    missing["not_found"]["movies"] = json!([{"ids":{"simkl":6}}]);
    w.queue(201, missing);
    let response = w
        .library(
            "DeleteRemoteEntries",
            json!({"externalIds":[external(SHOW,5),external(MOVIE,6)]}),
        )
        .await;
    assert_eq!(response["deletedExternalIds"], json!(["5"]));
    let calls = w.calls();
    assert_eq!(calls[0].path, "/sync/ratings/remove");
    assert_eq!(calls[1].path, "/sync/history/remove");
    assert_eq!(calls[0].data, calls[1].data);
}

#[tokio::test]
async fn mutations_split_and_never_advance_past_a_throttle() {
    let w = Wire::new().await;
    let entries: Vec<_> = (1..=101)
        .map(|id| json!({"externalId":external(MOVIE,id),"status":"WATCH_STATUS_PLAN_TO_WATCH"}))
        .collect();
    w.queue(201, accepted());
    w.queue(201, accepted());
    let response = w
        .library("UpsertRemoteEntries", json!({"entries":entries}))
        .await;
    assert_eq!(response["saved"].as_array().expect("saved").len(), 101);
    let calls = w.calls();
    assert_eq!(
        calls[0].data["movies"]
            .as_array()
            .expect("first chunk")
            .len(),
        100
    );
    assert_eq!(
        calls[1].data["movies"]
            .as_array()
            .expect("last chunk")
            .len(),
        1
    );
    w.queue(429, json!({"error":"app_limit_exceeded"}));
    let result = w
        .library(
            "DeleteRemoteEntries",
            json!({"externalIds":[external(MOVIE,101)]}),
        )
        .await;
    assert_eq!(result["code"], "resource_exhausted");
    assert_eq!(w.calls().len(), 1);
}

#[tokio::test]
async fn oauth_uses_the_mounted_secret_and_authenticated_settings() {
    let w = Wire::new().await;
    let redirect = "https://client.example.invalid/return";
    let missing = w
        .rpc("StartTrackerOAuth", json!({"redirectUri":redirect}))
        .await;
    assert_eq!(missing["code"], "invalid_argument");
    let start = w
        .rpc(
            "StartTrackerOAuth",
            json!({"redirectUri":redirect,"state":"example-state"}),
        )
        .await;
    let url = url::Url::parse(
        start["authorizationUrl"]
            .as_str()
            .expect("authorization URL"),
    )
    .expect("valid URL");
    assert!(
        url.query_pairs()
            .any(|(k, v)| k == "state" && v == "example-state")
    );
    assert!(!url.query_pairs().any(|(k, _)| k == "client_secret"));
    w.queue(200, json!({"access_token":"alice"}));
    w.queue(200, json!({"account":{"id":457}}));
    let exchange = w
        .rpc(
            "ExchangeTrackerOAuth",
            json!({"redirectUri":redirect,"code":"example"}),
        )
        .await;
    assert_eq!(exchange["auth"]["accountHandle"], "457");
    let calls = w.calls();
    assert_eq!(calls[0].path, "/oauth/token");
    assert_eq!(calls[1].path, "/users/settings");
    assert_eq!(calls[1].profile, "a");
    let result = w.rpc("RefreshTrackerOAuth", json!({})).await;
    assert_eq!(result["code"], "unimplemented");
}

#[tokio::test]
async fn clearing_a_rating_is_not_a_library_deletion() {
    let w = Wire::new().await;
    w.queue(201, deleted());
    let result = w
        .library(
            "UpsertRemoteEntries",
            json!({"entries":[{"externalId":external(ANIME,44),"scoreNormalized":0}]}),
        )
        .await;
    let calls = w.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].path, "/sync/ratings/remove");
    assert_eq!(calls[0].data, json!({"shows":[{"ids":{"simkl":44}}]}));
    assert_eq!(result["saved"][0]["externalId"]["value"], "44");
    assert!(result["saved"][0].get("scoreNormalized").is_none());
}
