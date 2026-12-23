//! Integration tests for `suyori-plugin-library-simkl` against a loopback mock Simkl API server.

#[path = "support/provider.rs"]
mod provider;
use http::Uri;
use provider::{spawn_mock_simkl, write_temp_secret};
use std::collections::HashMap;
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
use url::Url;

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
    assert_eq!(caps.native_id_provider, "simkl");
    assert_eq!(
        caps.supported_id_providers,
        vec![
            "simkl",
            "simkl_id",
            "mal",
            "anilist",
            "anidb",
            "imdb",
            "tmdb",
            "tvdb",
            "themoviedb",
            "thetvdb",
            "myanimelist",
            "mal_id",
            "anilist_id",
            "anidb_id",
            "imdb_id",
            "tmdb_id",
            "tvdb_id",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>()
    );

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
