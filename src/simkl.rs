//! Simkl API requests, typed protocol conversion and OAuth account linking.

mod activity;
mod entries;
mod mutation;
mod oauth;
mod pull;
mod rate;

use crate::config::SimklConfig;
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::MediaDomain;
use thiserror::Error;
use tokio::sync::RwLock;

pub use activity::{fetch_activity_watermark, normalize_cursor_to_rfc3339};
pub use entries::{
    normalized_score_to_simkl_rating, simkl_rating_to_normalized, simkl_status_to_watch_status,
    watch_status_to_simkl,
};
pub use mutation::{delete_entries, upsert_entries};
pub use oauth::{
    SimklOAuthTokenResponse, build_oauth_authorize_url, exchange_oauth_code, fetch_user_handle,
};
pub(crate) use pull::fetch_delta;
pub use pull::fetch_domain_entries;
pub use rate::{RATE_LIMIT_BUCKET_NAME, RateLimitSnapshot};

/// Canonical provider namespace identifier used in `ExternalId.provider`.
pub const SIMKL_PROVIDER: &str = "simkl";
/// Errors raised while communicating with Simkl REST or OAuth endpoints.
#[derive(Debug, Error)]
pub enum SimklError {
    /// Caller supplied invalid input.
    #[error("invalid Simkl request parameter: {0}")]
    InvalidArgument(String),

    /// Missing or invalid authentication context.
    #[error("Simkl authentication required or rejected: {0}")]
    Unauthenticated(String),

    /// The credential is valid but lacks permission.
    #[error("Simkl permission denied: {0}")]
    PermissionDenied(String),

    /// Required plugin configuration is missing (e.g., `SIMKL_CLIENT_ID` or client secret).
    #[error("Simkl plugin precondition not met: {0}")]
    FailedPrecondition(String),

    /// Upstream Simkl rate limit exceeded (HTTP 429).
    #[error("Simkl rate limit exceeded: {0}")]
    RateLimited(String),

    /// A provider throttle or temporary outage with a validated Retry-After deadline.
    #[error("Simkl requested backoff (HTTP {status})")]
    Backoff {
        /// HTTP status code, either 429 or 503.
        status: u16,
        /// A delta-seconds value or HTTP date from the upstream response.
        retry_after: reqwest::header::HeaderValue,
    },

    /// Upstream HTTP or JSON decoding error.
    #[error("Simkl upstream error: {0}")]
    Upstream(String),
}

/// Strict domain path selector enforcing Simkl's separated endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimklDomain {
    /// `/sync/all-items/anime`
    Anime,
    /// `/sync/all-items/shows`
    Show,
    /// `/sync/all-items/movies`
    Movie,
}

impl SimklDomain {
    /// Convert a Suyori [`MediaDomain`] into a strict [`SimklDomain`].
    pub fn from_proto(domain: EnumValue<MediaDomain>) -> Result<Self, SimklError> {
        match domain {
            EnumValue::Known(MediaDomain::MEDIA_DOMAIN_ANIME) => Ok(Self::Anime),
            EnumValue::Known(MediaDomain::MEDIA_DOMAIN_SHOW) => Ok(Self::Show),
            EnumValue::Known(MediaDomain::MEDIA_DOMAIN_MOVIE) => Ok(Self::Movie),
            _ => Err(SimklError::InvalidArgument(
                "Simkl requires an explicit MediaDomain (ANIME, SHOW, or MOVIE)".into(),
            )),
        }
    }

    /// Convert back to Suyori's [`MediaDomain`].
    pub const fn to_proto(self) -> MediaDomain {
        match self {
            Self::Anime => MediaDomain::MEDIA_DOMAIN_ANIME,
            Self::Show => MediaDomain::MEDIA_DOMAIN_SHOW,
            Self::Movie => MediaDomain::MEDIA_DOMAIN_MOVIE,
        }
    }

    /// Endpoint path suffix for `/sync/all-items/{segment}`.
    pub const fn all_items_segment(self) -> &'static str {
        match self {
            Self::Anime => "anime",
            Self::Show => "shows",
            Self::Movie => "movies",
        }
    }
}

fn require_client_id(config: &SimklConfig) -> Result<&str, SimklError> {
    config
        .client_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            SimklError::FailedPrecondition(
                "SIMKL_CLIENT_ID must be configured for Simkl API requests".into(),
            )
        })
}

fn require_access_token(token: &str) -> Result<&str, SimklError> {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        return Err(SimklError::Unauthenticated(
            "access_token is required for Simkl sync RPCs".into(),
        ));
    }
    Ok(trimmed)
}

struct Session<'a> {
    client: &'a Client,
    config: &'a SimklConfig,
    token: &'a str,
    rates: &'a RwLock<Option<RateLimitSnapshot>>,
}

impl<'a> Session<'a> {
    fn new(
        client: &'a Client,
        config: &'a SimklConfig,
        access_token: &'a str,
        rates: &'a RwLock<Option<RateLimitSnapshot>>,
    ) -> Result<Self, SimklError> {
        require_client_id(config)?;
        let token = require_access_token(access_token)?;
        Ok(Self {
            client,
            config,
            token,
            rates,
        })
    }

    fn request(&self, method: Method, path: &str) -> Result<RequestBuilder, SimklError> {
        Ok(api_request(self.client, self.config, method, path)?.bearer_auth(self.token))
    }

    async fn send(&self, request: RequestBuilder) -> Result<Response, SimklError> {
        send(request, self.rates).await
    }
}

fn api_request(
    client: &Client,
    config: &SimklConfig,
    method: Method,
    path: &str,
) -> Result<RequestBuilder, SimklError> {
    let client_id = require_client_id(config)?;
    let url = format!("{}{path}", config.api_base.trim_end_matches('/'));
    Ok(client
        .request(method, url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header("simkl-api-key", client_id)
        .query(&[
            ("app-name", "suyori"),
            ("app-version", env!("CARGO_PKG_VERSION")),
        ]))
}

async fn send(
    request: RequestBuilder,
    rates: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<Response, SimklError> {
    let (client, request) = request.build_split();
    let request =
        request.map_err(|_| SimklError::InvalidArgument("invalid Simkl request".into()))?;
    rate::pace(request.method()).await;
    let response = client
        .execute(request)
        .await
        .map_err(|_| SimklError::Upstream("Simkl request failed".into()))?;
    rate::record_rate_limit(&response, rates).await;
    rate::check_backoff(&response)?;
    Ok(response)
}

async fn decode_json_response<T: DeserializeOwned>(
    response: Response,
    endpoint: &str,
) -> Result<T, SimklError> {
    if response.status() == StatusCode::BAD_REQUEST {
        if response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|v| {
                v["error"]
                    .as_str()
                    .map(|e| e.eq_ignore_ascii_case("rate_limit"))
            })
            == Some(true)
        {
            return Err(SimklError::RateLimited("Simkl write in progress".into()));
        }
        return Err(SimklError::InvalidArgument(
            "Simkl rejected the request".into(),
        ));
    }
    check_http_status(response.status(), endpoint)?;
    response
        .json()
        .await
        .map_err(|_| SimklError::Upstream(format!("invalid JSON from Simkl {endpoint}")))
}

fn check_http_status(status: reqwest::StatusCode, endpoint: &str) -> Result<(), SimklError> {
    if status.is_success() {
        return Ok(());
    }
    match status.as_u16() {
        412 => Err(SimklError::FailedPrecondition(
            "Simkl application credentials rejected or throttled".into(),
        )),
        403 => Err(SimklError::PermissionDenied(
            "Simkl refused this operation".into(),
        )),
        401 => Err(SimklError::Unauthenticated(format!(
            "Simkl {endpoint} rejected credentials (HTTP {})",
            status.as_u16()
        ))),
        429 => Err(SimklError::RateLimited(format!(
            "Simkl {endpoint} rate limited (HTTP 429)"
        ))),
        400 | 422 => Err(SimklError::InvalidArgument(format!(
            "Simkl {endpoint} rejected the request"
        ))),
        code => Err(SimklError::Upstream(format!(
            "Simkl {endpoint} returned HTTP {code}"
        ))),
    }
}

/// Check gateway reachability without sending a user's access token.
pub async fn probe_health(
    client: &Client,
    config: &SimklConfig,
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<(), SimklError> {
    let probe = api_request(client, config, Method::GET, "/sync/activities")?;
    let response = send(probe, rate_limit).await?;
    match response.status() {
        StatusCode::UNAUTHORIZED => Ok(()),
        status => check_http_status(status, "/sync/activities"),
    }
}
