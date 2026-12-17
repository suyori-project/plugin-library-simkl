//! ConnectRPC `PluginLifecycle` and `LibraryPluginService` implementation for Simkl.

use std::sync::Arc;

use suyori_contracts::CONTRACT_VERSION;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Struct;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::common::v1::{MediaDomain, PageRequest, PageResponse, WatchStatus};
use suyori_contracts::suyori::plugin::v1::{
    DeleteRemoteEntriesRequest, DeleteRemoteEntriesResponse, ExchangeTrackerOAuthRequest,
    ExchangeTrackerOAuthResponse, GetActivityWatermarkRequest, GetActivityWatermarkResponse,
    GetLibraryCapabilitiesRequest, GetLibraryCapabilitiesResponse, LibraryCapabilities,
    LibraryPluginService, ListRemoteDeltaRequest, ListRemoteDeltaResponse,
    ListRemoteEntriesRequest, ListRemoteEntriesResponse, PluginCategory, PluginManifest,
    RateLimitBucket, RefreshTrackerOAuthRequest, RefreshTrackerOAuthResponse,
    StartTrackerOAuthRequest, StartTrackerOAuthResponse, TrackerAuthContext,
    UpsertRemoteEntriesRequest, UpsertRemoteEntriesResponse,
};
use suyori_plugin_sdk::handler::now_timestamp;
use suyori_plugin_sdk::{ConfigValidation, HealthReport, ManifestBuilder, PluginLifecycle};
use tokio::sync::RwLock;

use crate::config::SimklConfig;
use crate::simkl::{self, RateLimitSnapshot, SimklDomain, SimklError};

/// Plugin manifest identifier registered with Suyori Core.
pub const PLUGIN_ID: &str = "library_simkl";
/// Human-readable display name.
pub const PLUGIN_NAME: &str = "Simkl Library Sync";
/// SPDX license identifier matching the repository `LICENSE`.
pub const PLUGIN_LICENSE_SPDX: &str = "AGPL-3.0-or-later";

/// Suyori Library plugin synchronizing Anime, Show, and Movie watch lists with Simkl.
#[derive(Clone)]
pub struct SimklLibraryPlugin {
    inner: Arc<SimklLibraryInner>,
}

struct SimklLibraryInner {
    manifest: PluginManifest,
    config: SimklConfig,
    http: Result<reqwest::Client, String>,
    rate_limit: RwLock<Option<RateLimitSnapshot>>,
}

impl SimklLibraryPlugin {
    /// Construct a new [`SimklLibraryPlugin`] from declarative configuration.
    pub fn new(config: SimklConfig) -> Self {
        let manifest = build_manifest(&config);
        let http = reqwest::Client::builder()
            .timeout(config.request_timeout)
            .user_agent(format!(
                "suyori-plugin-library-simkl/{}",
                env!("CARGO_PKG_VERSION")
            ))
            .build()
            .map_err(|err| format!("failed to construct HTTP client: {err}"));

        Self {
            inner: Arc::new(SimklLibraryInner {
                manifest,
                config,
                http,
                rate_limit: RwLock::new(None),
            }),
        }
    }

    fn http_client(&self) -> Result<&reqwest::Client, ConnectError> {
        self.inner
            .http
            .as_ref()
            .map_err(|msg| ConnectError::internal(msg.clone()))
    }
}

impl PluginLifecycle for SimklLibraryPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.inner.manifest
    }

    async fn health_check(&self) -> HealthReport {
        let Ok(client) = self.http_client() else {
            return HealthReport::unhealthy("HTTP client initialization failed");
        };

        match simkl::probe_health(client, &self.inner.config, &self.inner.rate_limit).await {
            Ok(()) => HealthReport::healthy("Simkl API reachable")
                .with_detail("api_base", self.inner.config.api_base.clone())
                .with_detail(
                    "oauth_configured",
                    (self.inner.config.client_id.is_some()
                        && self.inner.config.client_secret.is_some())
                    .to_string(),
                ),
            Err(SimklError::RateLimited(msg)) => HealthReport::degraded(msg),
            Err(err) => HealthReport::unhealthy(format!("Simkl API unreachable: {err}")),
        }
    }

    async fn validate_config(&self, _config: Option<&Struct>) -> ConfigValidation {
        let mut validation = ConfigValidation::ok();
        if let Err(err) = self.inner.config.validate_urls() {
            validation = validation.with_error(err.to_string());
        }
        if self.inner.config.client_id.is_none() {
            validation = validation.with_warning(
                "SIMKL_CLIENT_ID is not set; Simkl API calls will return failed_precondition",
            );
        }
        if self.inner.config.client_secret.is_none() {
            validation = validation.with_warning(
                "SIMKL_CLIENT_SECRET_FILE is not set; OAuth token exchange will return failed_precondition",
            );
        }
        validation
    }

    async fn rate_limits(&self) -> Vec<RateLimitBucket> {
        let guard = self.inner.rate_limit.read().await;
        match guard.as_ref() {
            Some(snapshot) => vec![snapshot.to_proto()],
            None => Vec::new(),
        }
    }
}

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
            supports_episode_granularity: false,
            supports_rewatch_count: false,
            supports_notes: false,
            supports_custom_lists: false,
            supports_private_flag: false,
            supports_oauth_linking: true,
            score_max: 10,
            score_step: 1.0,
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

        let total_size = u64::try_from(all_entries.len()).unwrap_or(u64::MAX);
        let (offset, limit) = parse_page_request(req.page.as_option())?;

        let paged: Vec<_> = all_entries.into_iter().skip(offset).take(limit).collect();
        let next_offset = offset.saturating_add(paged.len());
        let next_page_token = if u64::try_from(next_offset).unwrap_or(u64::MAX) < total_size {
            next_offset.to_string()
        } else {
            String::new()
        };

        Ok(Response::new(ListRemoteEntriesResponse {
            entries: paged,
            page: MessageField::some(PageResponse {
                next_page_token,
                total_size: Some(total_size),
                ..Default::default()
            }),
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

        let since_cursor = if req.since_cursor.trim().is_empty() {
            None
        } else {
            Some(simkl::normalize_cursor_to_rfc3339(&req.since_cursor).map_err(map_simkl_error)?)
        };

        let client = self.http_client()?;
        let (upserted, watermark) = simkl::fetch_domain_entries(
            client,
            &self.inner.config,
            &auth.access_token,
            domain,
            since_cursor.as_deref(),
            &self.inner.rate_limit,
        )
        .await
        .map_err(map_simkl_error)?;

        let next_cursor = if !watermark.is_empty() {
            watermark
        } else {
            since_cursor.unwrap_or_default()
        };

        Ok(Response::new(ListRemoteDeltaResponse {
            upserted,
            deleted: Vec::new(),
            next_cursor,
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
            "Simkl OAuth 2.0 issues non-expiring access tokens and does not support refresh_token grants",
        ))
    }
}

fn build_manifest(config: &SimklConfig) -> PluginManifest {
    let mut builder = ManifestBuilder::new(
        PLUGIN_ID,
        PLUGIN_NAME,
        env!("CARGO_PKG_VERSION"),
        PLUGIN_LICENSE_SPDX,
    )
    .category(PluginCategory::PLUGIN_CATEGORY_LIBRARY)
    .domain(MediaDomain::MEDIA_DOMAIN_ANIME)
    .domain(MediaDomain::MEDIA_DOMAIN_SHOW)
    .domain(MediaDomain::MEDIA_DOMAIN_MOVIE)
    .supports_batching(true);

    for host in config.egress_hosts() {
        builder = builder.egress_host(host);
    }

    builder.build().unwrap_or_else(|_| PluginManifest {
        id: PLUGIN_ID.to_owned(),
        name: PLUGIN_NAME.to_owned(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        contract_version: CONTRACT_VERSION.to_owned(),
        license_spdx: PLUGIN_LICENSE_SPDX.to_owned(),
        categories: vec![EnumValue::from(PluginCategory::PLUGIN_CATEGORY_LIBRARY)],
        supported_domains: vec![
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
        ],
        supports_batching: true,
        ..Default::default()
    })
}

fn parse_page_request(page: Option<&PageRequest>) -> Result<(usize, usize), ConnectError> {
    let Some(req) = page else {
        return Ok((0, usize::MAX));
    };
    let offset = if req.page_token.trim().is_empty() {
        0
    } else {
        req.page_token.trim().parse::<usize>().map_err(|_| {
            ConnectError::invalid_argument(format!("invalid page_token `{}`", req.page_token))
        })?
    };
    let limit = if req.page_size == 0 {
        usize::MAX
    } else {
        usize::try_from(req.page_size).unwrap_or(usize::MAX)
    };
    Ok((offset, limit))
}

fn map_simkl_error(err: SimklError) -> ConnectError {
    match err {
        SimklError::InvalidArgument(msg) => ConnectError::invalid_argument(msg),
        SimklError::Unauthenticated(msg) => ConnectError::unauthenticated(msg),
        SimklError::FailedPrecondition(msg) => ConnectError::failed_precondition(msg),
        SimklError::RateLimited(msg) => ConnectError::resource_exhausted(msg),
        SimklError::Upstream(msg) => ConnectError::unavailable(msg),
    }
}
