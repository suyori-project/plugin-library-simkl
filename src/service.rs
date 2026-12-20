//! Simkl plugin lifecycle and transport configuration.

mod library;
mod pages;

use crate::config::SimklConfig;
use crate::simkl::{self, RateLimitSnapshot, SimklError};
use std::sync::Arc;
use suyori_contracts::CONTRACT_VERSION;
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::buffa_types::google::protobuf::Struct;
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::MediaDomain;
use suyori_contracts::suyori::plugin::v1::{PluginCategory, PluginManifest, RateLimitBucket};
use suyori_plugin_sdk::{ConfigValidation, HealthReport, ManifestBuilder, PluginLifecycle};
use tokio::sync::RwLock;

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
        let http = config
            .validate_urls()
            .map_err(|reason| reason.to_string())
            .and_then(|()| {
                reqwest::Client::builder()
                    .timeout(config.request_timeout)
                    .redirect(reqwest::redirect::Policy::none())
                    .user_agent(format!(
                        "suyori-plugin-library-simkl/{}",
                        env!("CARGO_PKG_VERSION")
                    ))
                    .build()
                    .map_err(|err| format!("failed to construct HTTP client: {err}"))
            });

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
            Err(SimklError::Backoff { status: 429, .. }) => {
                HealthReport::degraded("Simkl throttled requests")
            }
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

fn map_simkl_error(err: SimklError) -> ConnectError {
    match err {
        SimklError::InvalidArgument(msg) => ConnectError::invalid_argument(msg),
        SimklError::Unauthenticated(msg) => ConnectError::unauthenticated(msg),
        SimklError::PermissionDenied(msg) => ConnectError::permission_denied(msg),
        SimklError::FailedPrecondition(msg) => ConnectError::failed_precondition(msg),
        SimklError::Backoff {
            status,
            retry_after,
        } => {
            let mut headers = reqwest::header::HeaderMap::new();
            headers.insert(reqwest::header::RETRY_AFTER, retry_after);
            let error = if status == 429 {
                ConnectError::resource_exhausted("Simkl throttled requests")
            } else {
                ConnectError::unavailable("Simkl temporarily unavailable")
            };
            error.with_headers(headers)
        }
        SimklError::RateLimited(msg) => ConnectError::resource_exhausted(msg),
        SimklError::Upstream(msg) => ConnectError::unavailable(msg),
    }
}
