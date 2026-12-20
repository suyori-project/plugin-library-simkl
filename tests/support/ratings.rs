use super::*;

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
    assert_eq!(result["upserted"][0]["clearScore"], true);
    assert_eq!(result["nextCursor"], "2026-06-01T09:30:00Z");
    assert!(result.get("isFullSnapshot").is_none());
    let calls = w.calls();
    assert_eq!(calls[2].path, "/sync/ratings/shows");
    assert_eq!(calls[2].query["date_from"], CURSOR);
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
    assert_eq!(result["saved"][0]["clearScore"], true);
    assert!(result["saved"][0].get("scoreNormalized").is_none());
}

#[tokio::test]
async fn rating_omission_is_unknown_and_bad_ratings_never_advance_the_cursor() {
    let w = Wire::new().await;
    let mut omitted = shows();
    omitted["shows"][0]
        .as_object_mut()
        .expect("row")
        .remove("user_rating");
    w.queue(200, activities());
    w.queue(200, omitted.clone());
    let result = w.delta(SHOW, "", "").await;
    let entry = &result["upserted"][0];
    assert!(
        entry.is_object()
            && entry.get("clearScore").is_none()
            && entry.get("scoreNormalized").is_none()
    );

    let mut changed = activities();
    changed["tv_shows"]["rated_at"] = json!("2026-06-01T09:30:00Z");
    for value in [None, Some(11)] {
        let mut bad = omitted.clone();
        if let Some(v) = value {
            bad["shows"][0]["user_rating"] = json!(v);
        }
        w.queue(200, changed.clone());
        w.queue(200, shows());
        w.queue(200, bad);
        let error = w.delta(SHOW, CURSOR, "").await;
        assert_eq!(error["code"], "unavailable");
        assert!(error.get("nextCursor").is_none());
    }
    assert_eq!(w.calls().len(), 8);
}

#[tokio::test]
async fn explicit_clear_only_sends_the_rating_removal_and_rejects_unwritable_fields() {
    let w = Wire::new().await;
    w.queue(201, deleted());
    let out = w
        .library(
            "UpsertRemoteEntries",
            json!({"entries":[
                {"externalId":external(SHOW,1),"clearScore":true},
                {"externalId":external(SHOW,2),"clearScore":true,"scoreNormalized":90},
                {"externalId":external(SHOW,3),"clearNotes":true},
                {"externalId":external(SHOW,4),"clearCustomLists":true},
                {"externalId":external(SHOW,5),"scoreNormalized":101},
                {"externalId":external(SHOW,6),"status":"WATCH_STATUS_COMPLETED","rewatchCount":1},
                {"externalId":external(SHOW,7),"isPrivate":true,"clearScore":true}
            ]}),
        )
        .await;
    assert_eq!(out["saved"][0]["clearScore"], true);
    assert_eq!(
        out["failedExternalIds"],
        json!(["2", "3", "4", "5", "6", "7"])
    );
    let calls = w.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].path, "/sync/ratings/remove");
    assert_eq!(calls[0].data, json!({"shows":[{"ids":{"simkl":1}}]}));
}

#[tokio::test]
async fn status_change_is_not_acknowledged_when_its_rating_clear_was_throttled() {
    let w = Wire::new().await;
    let input = json!({"entries":[{"externalId":external(SHOW,5),
        "status":"WATCH_STATUS_PLAN_TO_WATCH","clearScore":true}]});
    w.queue(201, accepted());
    w.queue(429, json!({}));
    let failed = w.library("UpsertRemoteEntries", input.clone()).await;
    assert_eq!(failed["code"], "resource_exhausted");
    assert!(failed.get("saved").is_none());
    w.queue(201, accepted());
    w.queue(201, deleted());
    let retried = w.library("UpsertRemoteEntries", input).await;
    assert_eq!(retried["saved"][0]["clearScore"], true);
    let calls = w.calls();
    for pair in calls.as_chunks::<2>().0 {
        assert_eq!(pair[0].path, "/sync/add-to-list");
        assert_eq!(pair[1].path, "/sync/ratings/remove");
    }
    assert_eq!(calls.len(), 4);
}
