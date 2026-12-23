use super::{SimklLibraryPlugin, map_simkl_error, pages};
use crate::simkl::{self, SimklDomain};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::common::v1::{MediaDomain, WatchStatus};
use suyori_contracts::suyori::plugin::v1::{
    DeleteRemoteEntriesRequest, DeleteRemoteEntriesResponse, ExchangeTrackerOAuthRequest,
    ExchangeTrackerOAuthResponse, GetActivityWatermarkRequest, GetActivityWatermarkResponse,
    GetLibraryCapabilitiesRequest, GetLibraryCapabilitiesResponse, LibraryCapabilities,
    LibraryPluginService, ListRemoteDeltaRequest, ListRemoteDeltaResponse,
    ListRemoteEntriesRequest, ListRemoteEntriesResponse, RefreshTrackerOAuthRequest,
    RefreshTrackerOAuthResponse, StartTrackerOAuthRequest, StartTrackerOAuthResponse,
    TrackerAuthContext, UpsertRemoteEntriesRequest, UpsertRemoteEntriesResponse,
};
use suyori_plugin_sdk::handler::now_timestamp;
impl LibraryPluginService for SimklLibraryPlugin {
    async fn get_library_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, GetLibraryCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetLibraryCapabilitiesResponse> + Send + use<'a>> {
        // Explicitly omits WATCH_STATUS_REWATCHING so Suyori Core degrades safely.
        let capabilities = LibraryCapabilities {
            supported_domains: vec![
                EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
                EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW),
                EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
            ],
            supported_statuses: vec![
                EnumValue::from(WatchStatus::WATCH_STATUS_WATCHING),
                EnumValue::from(WatchStatus::WATCH_STATUS_PAUSED),
                EnumValue::from(WatchStatus::WATCH_STATUS_COMPLETED),
                EnumValue::from(WatchStatus::WATCH_STATUS_PLAN_TO_WATCH),
                EnumValue::from(WatchStatus::WATCH_STATUS_DROPPED),
            ],
            supports_pull: true,
            supports_push: true,
            supports_delete: true,
            supports_delta_cursor: true,
            supports_activity_watermark: true,
            supports_episode_granularity: true,
            supports_rewatch_count: false,
            supports_notes: false,
            supports_custom_lists: false,
            supports_private_flag: false,
            supports_oauth_linking: self.inner.config.client_secret.is_some()
                && self.inner.config.client_id.is_some(),
            score_max: 10,
            score_step: 1.0,
            native_id_provider: simkl::SIMKL_PROVIDER.to_owned(),
            supported_id_providers: vec![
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
            .collect(),
            ..Default::default()
        };

        Ok(Response::new(GetLibraryCapabilitiesResponse {
            capabilities: MessageField::some(capabilities),
            ..Default::default()
        }))
    }

    async fn get_activity_watermark<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, GetActivityWatermarkRequest>,
    ) -> ServiceResult<impl Encodable<GetActivityWatermarkResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let auth = req
            .auth
            .into_option()
            .ok_or_else(|| ConnectError::unauthenticated("TrackerAuthContext is required"))?;

        let client = self.http_client()?;
        let watermark = simkl::fetch_activity_watermark(
            client,
            &self.inner.config,
            &auth.access_token,
            &req.domains,
            &self.inner.rate_limit,
        )
        .await
        .map_err(map_simkl_error)?;

        Ok(Response::new(GetActivityWatermarkResponse {
            watermark,
            checked_at: MessageField::some(now_timestamp()),
            ..Default::default()
        }))
    }

    async fn list_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ListRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<ListRemoteEntriesResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let domain = SimklDomain::from_proto(req.domain).map_err(map_simkl_error)?;
        let auth = req
            .auth
            .into_option()
            .ok_or_else(|| ConnectError::unauthenticated("TrackerAuthContext is required"))?;

        let client = self.http_client()?;
        let (all_entries, watermark) = simkl::fetch_domain_entries(
            client,
            &self.inner.config,
            &auth.access_token,
            domain,
            None,
            &self.inner.rate_limit,
        )
        .await
        .map_err(map_simkl_error)?;
        let page = req.page.as_option();
        let (entries, page) = pages::page(
            all_entries,
            &watermark,
            page.map_or("", |p| &p.page_token),
            page.map_or(0, |p| p.page_size),
        )?;
        Ok(Response::new(ListRemoteEntriesResponse {
            entries,
            page: MessageField::some(page),
            watermark,
            ..Default::default()
        }))
    }
    async fn list_remote_delta<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ListRemoteDeltaRequest>,
    ) -> ServiceResult<impl Encodable<ListRemoteDeltaResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let domain = SimklDomain::from_proto(req.domain).map_err(map_simkl_error)?;
        let auth = req
            .auth
            .into_option()
            .ok_or_else(|| ConnectError::unauthenticated("TrackerAuthContext is required"))?;

        let delta = simkl::fetch_delta(
            self.http_client()?,
            &self.inner.config,
            &auth.access_token,
            domain,
            &req.since_cursor,
            &self.inner.rate_limit,
        )
        .await
        .map_err(map_simkl_error)?;
        let (upserted, page) = pages::page(delta.entries, &delta.cursor, &req.page_token, 0)?;
        Ok(Response::new(ListRemoteDeltaResponse {
            upserted,
            is_full_snapshot: delta.full,
            next_cursor: if page.next_page_token.is_empty() {
                delta.cursor
            } else {
                String::new()
            },
            next_page_token: page.next_page_token,
            ..Default::default()
        }))
    }
    async fn upsert_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, UpsertRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<UpsertRemoteEntriesResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let auth = req
            .auth
            .into_option()
            .ok_or_else(|| ConnectError::unauthenticated("TrackerAuthContext is required"))?;

        let client = self.http_client()?;
        let (saved, failed_external_ids) = simkl::upsert_entries(
            client,
            &self.inner.config,
            &auth.access_token,
            &req.entries,
            &self.inner.rate_limit,
        )
        .await
        .map_err(map_simkl_error)?;

        Ok(Response::new(UpsertRemoteEntriesResponse {
            saved,
            failed_external_ids,
            ..Default::default()
        }))
    }

    async fn delete_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, DeleteRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<DeleteRemoteEntriesResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let auth = req
            .auth
            .into_option()
            .ok_or_else(|| ConnectError::unauthenticated("TrackerAuthContext is required"))?;

        let client = self.http_client()?;
        let deleted_external_ids = simkl::delete_entries(
            client,
            &self.inner.config,
            &auth.access_token,
            &req.external_ids,
            &self.inner.rate_limit,
        )
        .await
        .map_err(map_simkl_error)?;

        Ok(Response::new(DeleteRemoteEntriesResponse {
            deleted_external_ids,
            ..Default::default()
        }))
    }

    async fn start_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, StartTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<StartTrackerOAuthResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let authorization_url =
            simkl::build_oauth_authorize_url(&self.inner.config, &req.redirect_uri, &req.state)
                .map_err(map_simkl_error)?;

        Ok(Response::new(StartTrackerOAuthResponse {
            authorization_url,
            ..Default::default()
        }))
    }

    async fn exchange_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ExchangeTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<ExchangeTrackerOAuthResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let client = self.http_client()?;
        let token =
            simkl::exchange_oauth_code(client, &self.inner.config, &req.code, &req.redirect_uri)
                .await
                .map_err(map_simkl_error)?;

        let account_handle = simkl::fetch_user_handle(
            client,
            &self.inner.config,
            &token.access_token,
            &self.inner.rate_limit,
        )
        .await
        .unwrap_or_default();

        Ok(Response::new(ExchangeTrackerOAuthResponse {
            auth: MessageField::some(TrackerAuthContext {
                account_handle,
                access_token: token.access_token,
                refresh_token: String::new(),
                expires_at: MessageField::none(),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn refresh_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, RefreshTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<RefreshTrackerOAuthResponse> + Send + use<'a>> {
        Err::<Response<RefreshTrackerOAuthResponse>, _>(ConnectError::unimplemented(
            "Simkl AUTH V1 does not issue refresh tokens",
        ))
    }
}
