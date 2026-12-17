//! Simkl REST API & OAuth 2.0 protocol client with strict 3-domain separation.

use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use serde_json::{Map, Value, json};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::suyori::common::v1::{ExternalId, MediaDomain, WatchStatus};
use suyori_contracts::suyori::plugin::v1::{RateLimitBucket, RemoteLibraryEntry};
use thiserror::Error;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::RwLock;
use url::Url;

use crate::config::SimklConfig;
use crate::service::PLUGIN_ID;

/// Rate-limit bucket identifier reported in `GetRateLimitStatus`.
pub const RATE_LIMIT_BUCKET_NAME: &str = "simkl_api";
/// Canonical provider namespace identifier used in `ExternalId.provider`.
pub const SIMKL_PROVIDER: &str = "simkl";

/// Live Simkl HTTP rate-limit snapshot parsed from response headers.
#[derive(Debug, Clone)]
pub struct RateLimitSnapshot {
    /// Request quota per window (`X-RateLimit-Limit`).
    pub limit: u32,
    /// Remaining requests in the current window (`X-RateLimit-Remaining`).
    pub remaining: u32,
    /// Optional reset timestamp (`X-RateLimit-Reset` or `Retry-After`).
    pub reset_at: Option<Timestamp>,
}

impl RateLimitSnapshot {
    /// Convert to Suyori's Protobuf [`RateLimitBucket`].
    pub fn to_proto(&self) -> RateLimitBucket {
        RateLimitBucket {
            bucket_name: RATE_LIMIT_BUCKET_NAME.to_owned(),
            limit: self.limit,
            remaining: self.remaining,
            reset_at: self
                .reset_at
                .clone()
                .map(MessageField::some)
                .unwrap_or_else(MessageField::none),
            ..Default::default()
        }
    }
}

/// Errors raised while communicating with Simkl REST or OAuth endpoints.
#[derive(Debug, Error)]
pub enum SimklError {
    /// Caller supplied invalid input.
    #[error("invalid Simkl request parameter: {0}")]
    InvalidArgument(String),

    /// Missing or invalid authentication context.
    #[error("Simkl authentication required or rejected: {0}")]
    Unauthenticated(String),

    /// Required plugin configuration is missing (e.g., `SIMKL_CLIENT_ID` or client secret).
    #[error("Simkl plugin precondition not met: {0}")]
    FailedPrecondition(String),

    /// Upstream Simkl rate limit exceeded (HTTP 429).
    #[error("Simkl rate limit exceeded: {0}")]
    RateLimited(String),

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

#[derive(Debug, Deserialize)]
struct FlexibleId(Value);

impl FlexibleId {
    fn as_id_string(&self) -> Option<String> {
        match &self.0 {
            Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct SimklActivitiesResponse {
    #[serde(default)]
    all: Option<String>,
    #[serde(default)]
    anime: Option<SimklActivityDomain>,
    #[serde(default)]
    tv_shows: Option<SimklActivityDomain>,
    #[serde(default)]
    movies: Option<SimklActivityDomain>,
}

#[derive(Debug, Default, Deserialize)]
struct SimklActivityDomain {
    #[serde(default)]
    all: Option<String>,
    #[serde(default)]
    rated_at: Option<String>,
    #[serde(default)]
    plantowatch: Option<String>,
    #[serde(default)]
    watching: Option<String>,
    #[serde(default)]
    completed: Option<String>,
    #[serde(default)]
    hold: Option<String>,
    #[serde(default)]
    dropped: Option<String>,
    #[serde(default)]
    removed_from_list: Option<String>,
}

impl SimklActivityDomain {
    fn latest_timestamp(&self) -> Option<(OffsetDateTime, String)> {
        let candidates = [
            self.all.as_deref(),
            self.rated_at.as_deref(),
            self.plantowatch.as_deref(),
            self.watching.as_deref(),
            self.completed.as_deref(),
            self.hold.as_deref(),
            self.dropped.as_deref(),
            self.removed_from_list.as_deref(),
        ];
        latest_iso_timestamp(candidates.into_iter().flatten())
    }
}

#[derive(Debug, Default, Deserialize)]
struct SimklAllItemsResponse {
    #[serde(default)]
    anime: Vec<SimklListItem>,
    #[serde(default)]
    shows: Vec<SimklListItem>,
    #[serde(default)]
    movies: Vec<SimklListItem>,
}

#[derive(Debug, Deserialize)]
struct SimklListItem {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    last_watched_at: Option<String>,
    #[serde(default)]
    user_rated_at: Option<String>,
    #[serde(default)]
    added_to_watchlist_at: Option<String>,
    #[serde(default)]
    user_rating: Option<u32>,
    #[serde(default)]
    watched_episodes_count: Option<u32>,
    #[serde(default)]
    show: Option<SimklMediaObject>,
    #[serde(default)]
    movie: Option<SimklMediaObject>,
}

#[derive(Debug, Deserialize)]
struct SimklMediaObject {
    #[serde(default)]
    ids: SimklIds,
}

#[derive(Debug, Default, Deserialize)]
struct SimklIds {
    #[serde(default)]
    simkl: Option<FlexibleId>,
    #[serde(default)]
    mal: Option<FlexibleId>,
    #[serde(default)]
    anilist: Option<FlexibleId>,
    #[serde(default)]
    anidb: Option<FlexibleId>,
    #[serde(default)]
    imdb: Option<FlexibleId>,
    #[serde(default)]
    tmdb: Option<FlexibleId>,
    #[serde(default)]
    tvdb: Option<FlexibleId>,
}

#[derive(Debug, Default, Deserialize)]
struct SimklMutationResponse {
    #[serde(default)]
    not_found: Option<SimklNotFound>,
}

#[derive(Debug, Default, Deserialize)]
struct SimklNotFound {
    #[serde(default)]
    shows: Vec<SimklMediaObject>,
    #[serde(default)]
    movies: Vec<SimklMediaObject>,
}

#[derive(Debug, Default, Deserialize)]
struct SimklUserSettingsResponse {
    #[serde(default)]
    user: Option<SimklUserNode>,
    #[serde(default)]
    account: Option<SimklAccountNode>,
}

#[derive(Debug, Default, Deserialize)]
struct SimklUserNode {
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct SimklAccountNode {
    #[serde(default)]
    id: Option<FlexibleId>,
}

/// Simkl OAuth 2.0 token response payload.
#[derive(Debug, Deserialize)]
pub struct SimklOAuthTokenResponse {
    /// Bearer access token issued by Simkl.
    pub access_token: String,
    /// Optional token scope.
    #[serde(default)]
    pub scope: Option<String>,
}

/// Probe Simkl API reachability for `PluginService::HealthCheck`.
///
/// A 2xx response or a 401/403 authentication challenge from the API gateway proves reachability
/// without requiring a global user token.
pub async fn probe_health(
    client: &reqwest::Client,
    config: &SimklConfig,
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<(), SimklError> {
    let url = format!("{}/sync/activities", config.api_base.trim_end_matches('/'));
    let mut req = client
        .get(&url)
        .header(reqwest::header::ACCEPT, "application/json");
    if let Some(client_id) = config
        .client_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        req = req.header("simkl-api-key", client_id);
    }

    let response = req
        .send()
        .await
        .map_err(|err| SimklError::Upstream(format!("Simkl health probe failed: {err}")))?;

    record_rate_limit(response.headers(), rate_limit).await;

    let status = response.status();
    if status.is_success() || status.as_u16() == 401 || status.as_u16() == 403 {
        return Ok(());
    }
    if status.as_u16() == 429 {
        return Err(SimklError::RateLimited(
            "Simkl API returned HTTP 429 during health probe".into(),
        ));
    }
    Err(SimklError::Upstream(format!(
        "Simkl health probe returned HTTP {}",
        status.as_u16()
    )))
}

/// Fetch user activity timestamps from `GET /sync/activities`, scoped to requested domains.
pub async fn fetch_activity_watermark(
    client: &reqwest::Client,
    config: &SimklConfig,
    access_token: &str,
    domains: &[EnumValue<MediaDomain>],
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<String, SimklError> {
    let client_id = require_client_id(config)?;
    let token = require_access_token(access_token)?;

    let mut requested = Vec::new();
    for &d in domains {
        requested.push(SimklDomain::from_proto(d)?);
    }

    let url = format!("{}/sync/activities", config.api_base.trim_end_matches('/'));
    let response = client
        .get(&url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header("simkl-api-key", client_id)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|err| SimklError::Upstream(format!("Simkl /sync/activities failed: {err}")))?;

    record_rate_limit(response.headers(), rate_limit).await;
    let body: SimklActivitiesResponse = decode_json_response(response, "/sync/activities").await?;

    if requested.is_empty() {
        let mut candidates = Vec::new();
        if let Some(all) = body.all {
            candidates.push(all);
        }
        for section in [
            body.anime.as_ref(),
            body.tv_shows.as_ref(),
            body.movies.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            if let Some((_, raw)) = section.latest_timestamp() {
                candidates.push(raw);
            }
        }
        return Ok(latest_iso_timestamp(candidates.iter().map(String::as_str))
            .map(|(_, s)| s)
            .unwrap_or_default());
    }

    let mut domain_timestamps = Vec::new();
    for domain in requested {
        let section = match domain {
            SimklDomain::Anime => body.anime.as_ref(),
            SimklDomain::Show => body.tv_shows.as_ref(),
            SimklDomain::Movie => body.movies.as_ref(),
        };
        if let Some(sec) = section
            && let Some((_, raw)) = sec.latest_timestamp()
        {
            domain_timestamps.push(raw);
        }
    }

    if let Some((_, best)) = latest_iso_timestamp(domain_timestamps.iter().map(String::as_str)) {
        return Ok(best);
    }

    Ok(body.all.unwrap_or_default())
}

/// Fetch all remote library entries for one strict Simkl domain via `/sync/all-items/{anime,shows,movies}`.
///
/// When `date_from` is provided, sends `?date_from=<iso8601>` to fetch delta updates.
pub async fn fetch_domain_entries(
    client: &reqwest::Client,
    config: &SimklConfig,
    access_token: &str,
    domain: SimklDomain,
    date_from: Option<&str>,
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<(Vec<RemoteLibraryEntry>, String), SimklError> {
    let client_id = require_client_id(config)?;
    let token = require_access_token(access_token)?;

    let endpoint = format!(
        "{}/sync/all-items/{}",
        config.api_base.trim_end_matches('/'),
        domain.all_items_segment()
    );
    let mut parsed_url = Url::parse(&endpoint)
        .map_err(|err| SimklError::FailedPrecondition(format!("invalid Simkl URL: {err}")))?;
    if let Some(cursor) = date_from.map(str::trim).filter(|s| !s.is_empty()) {
        let normalized = normalize_cursor_to_rfc3339(cursor)?;
        parsed_url
            .query_pairs_mut()
            .append_pair("date_from", &normalized);
    }

    let response = client
        .get(parsed_url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header("simkl-api-key", client_id)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|err| {
            SimklError::Upstream(format!(
                "Simkl /sync/all-items/{} failed: {err}",
                domain.all_items_segment()
            ))
        })?;

    record_rate_limit(response.headers(), rate_limit).await;

    // Simkl may return HTTP 204 No Content when no items match a delta query.
    if response.status().as_u16() == 204 {
        return Ok((Vec::new(), date_from.unwrap_or_default().to_owned()));
    }

    let payload: SimklAllItemsResponse = decode_json_response(
        response,
        match domain {
            SimklDomain::Anime => "/sync/all-items/anime",
            SimklDomain::Show => "/sync/all-items/shows",
            SimklDomain::Movie => "/sync/all-items/movies",
        },
    )
    .await?;

    // Strictly select only the domain array corresponding to the requested endpoint.
    let raw_items = match domain {
        SimklDomain::Anime => payload.anime,
        SimklDomain::Show => payload.shows,
        SimklDomain::Movie => payload.movies,
    };

    let mut entries = Vec::with_capacity(raw_items.len());
    let mut watermark_candidates = Vec::new();
    for item in raw_items {
        if let Some((entry, latest_iso)) = map_item_to_proto(&item, domain) {
            if let Some(ts) = latest_iso {
                watermark_candidates.push(ts);
            }
            entries.push(entry);
        }
    }

    let watermark = latest_iso_timestamp(watermark_candidates.iter().map(String::as_str))
        .map(|(_, raw)| raw)
        .unwrap_or_default();

    Ok((entries, watermark))
}

/// Push library status and optional rating updates to Simkl via `/sync/add-to-list` and `/sync/ratings`.
pub async fn upsert_entries(
    client: &reqwest::Client,
    config: &SimklConfig,
    access_token: &str,
    entries: &[RemoteLibraryEntry],
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<(Vec<RemoteLibraryEntry>, Vec<String>), SimklError> {
    let client_id = require_client_id(config)?;
    let token = require_access_token(access_token)?;

    let mut list_shows = Vec::new();
    let mut list_movies = Vec::new();
    let mut rating_shows = Vec::new();
    let mut rating_movies = Vec::new();

    let mut accepted = Vec::new();
    let mut failed_external_ids = Vec::new();

    for entry in entries {
        let Some(ext) = entry.external_id.as_option() else {
            tracing::warn!("skipping Simkl upsert entry without external_id");
            failed_external_ids.push(String::new());
            continue;
        };

        let Ok(domain) = SimklDomain::from_proto(ext.domain) else {
            tracing::warn!(
                external_id = %ext.value,
                "skipping Simkl upsert entry with unsupported MediaDomain"
            );
            failed_external_ids.push(ext.value.clone());
            continue;
        };

        let Some(ids_obj) = external_id_to_simkl_ids(ext) else {
            tracing::warn!(
                provider = %ext.provider,
                external_id = %ext.value,
                "skipping Simkl upsert entry with unrecognized external_id"
            );
            failed_external_ids.push(ext.value.clone());
            continue;
        };

        let mapped_status = match entry.status {
            EnumValue::Known(WatchStatus::WATCH_STATUS_UNSPECIFIED) => None,
            EnumValue::Known(status) => match watch_status_to_simkl(status) {
                Some(s) => Some(s),
                None => {
                    tracing::warn!(
                        external_id = %ext.value,
                        status = ?status,
                        "Simkl does not natively support this WatchStatus; rejecting entry push"
                    );
                    failed_external_ids.push(ext.value.clone());
                    continue;
                }
            },
            EnumValue::Unknown(_) => {
                failed_external_ids.push(ext.value.clone());
                continue;
            }
        };

        let mapped_rating = entry
            .score_normalized
            .and_then(normalized_score_to_simkl_rating);

        if mapped_status.is_none() && mapped_rating.is_none() {
            failed_external_ids.push(ext.value.clone());
            continue;
        }

        if let Some(simkl_status) = mapped_status {
            let item = json!({
                "to": simkl_status,
                "ids": ids_obj,
            });
            match domain {
                SimklDomain::Movie => list_movies.push(item),
                SimklDomain::Anime | SimklDomain::Show => list_shows.push(item),
            }
        }

        if let Some(rating) = mapped_rating {
            let item = json!({
                "rating": rating,
                "ids": ids_obj,
            });
            match domain {
                SimklDomain::Movie => rating_movies.push(item),
                SimklDomain::Anime | SimklDomain::Show => rating_shows.push(item),
            }
        }

        accepted.push((ext.value.clone(), entry.clone()));
    }

    let mut not_found_ids = BTreeSet::new();

    if !list_shows.is_empty() || !list_movies.is_empty() {
        let mut body = Map::new();
        if !list_shows.is_empty() {
            body.insert("shows".to_owned(), Value::Array(list_shows));
        }
        if !list_movies.is_empty() {
            body.insert("movies".to_owned(), Value::Array(list_movies));
        }

        let url = format!("{}/sync/add-to-list", config.api_base.trim_end_matches('/'));
        let response = client
            .post(&url)
            .header(reqwest::header::ACCEPT, "application/json")
            .header("simkl-api-key", client_id)
            .bearer_auth(token)
            .json(&Value::Object(body))
            .send()
            .await
            .map_err(|err| {
                SimklError::Upstream(format!("Simkl /sync/add-to-list failed: {err}"))
            })?;

        record_rate_limit(response.headers(), rate_limit).await;
        let resp_body: SimklMutationResponse =
            decode_optional_json_response(response, "/sync/add-to-list").await?;
        collect_not_found_ids(resp_body.not_found.as_ref(), &mut not_found_ids);
    }

    if !rating_shows.is_empty() || !rating_movies.is_empty() {
        let mut body = Map::new();
        if !rating_shows.is_empty() {
            body.insert("shows".to_owned(), Value::Array(rating_shows));
        }
        if !rating_movies.is_empty() {
            body.insert("movies".to_owned(), Value::Array(rating_movies));
        }

        let url = format!("{}/sync/ratings", config.api_base.trim_end_matches('/'));
        let response = client
            .post(&url)
            .header(reqwest::header::ACCEPT, "application/json")
            .header("simkl-api-key", client_id)
            .bearer_auth(token)
            .json(&Value::Object(body))
            .send()
            .await
            .map_err(|err| SimklError::Upstream(format!("Simkl /sync/ratings failed: {err}")))?;

        record_rate_limit(response.headers(), rate_limit).await;
        let resp_body: SimklMutationResponse =
            decode_optional_json_response(response, "/sync/ratings").await?;
        collect_not_found_ids(resp_body.not_found.as_ref(), &mut not_found_ids);
    }

    let mut saved = Vec::new();
    for (id_value, entry) in accepted {
        if not_found_ids.contains(&id_value) {
            failed_external_ids.push(id_value);
        } else {
            saved.push(entry);
        }
    }

    Ok((saved, failed_external_ids))
}

/// Remove entries from a Simkl library via `POST /sync/history/remove`.
pub async fn delete_entries(
    client: &reqwest::Client,
    config: &SimklConfig,
    access_token: &str,
    external_ids: &[ExternalId],
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<Vec<String>, SimklError> {
    let client_id = require_client_id(config)?;
    let token = require_access_token(access_token)?;

    let mut shows = Vec::new();
    let mut movies = Vec::new();
    let mut requested_values = Vec::new();

    for ext in external_ids {
        let domain = SimklDomain::from_proto(ext.domain)?;
        let Some(ids_obj) = external_id_to_simkl_ids(ext) else {
            return Err(SimklError::InvalidArgument(format!(
                "unsupported external_id `{}:{}` for Simkl delete",
                ext.provider, ext.value
            )));
        };
        let item = json!({ "ids": ids_obj });
        match domain {
            SimklDomain::Movie => movies.push(item),
            SimklDomain::Anime | SimklDomain::Show => shows.push(item),
        }
        requested_values.push(ext.value.clone());
    }

    if shows.is_empty() && movies.is_empty() {
        return Ok(Vec::new());
    }

    let mut body = Map::new();
    if !shows.is_empty() {
        body.insert("shows".to_owned(), Value::Array(shows));
    }
    if !movies.is_empty() {
        body.insert("movies".to_owned(), Value::Array(movies));
    }

    let url = format!(
        "{}/sync/history/remove",
        config.api_base.trim_end_matches('/')
    );
    let response = client
        .post(&url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header("simkl-api-key", client_id)
        .bearer_auth(token)
        .json(&Value::Object(body))
        .send()
        .await
        .map_err(|err| SimklError::Upstream(format!("Simkl /sync/history/remove failed: {err}")))?;

    record_rate_limit(response.headers(), rate_limit).await;
    let resp_body: SimklMutationResponse =
        decode_optional_json_response(response, "/sync/history/remove").await?;

    let mut not_found_ids = BTreeSet::new();
    collect_not_found_ids(resp_body.not_found.as_ref(), &mut not_found_ids);

    Ok(requested_values
        .into_iter()
        .filter(|val| !not_found_ids.contains(val))
        .collect())
}

/// Build a Simkl OAuth 2.0 authorization URL.
pub fn build_oauth_authorize_url(
    config: &SimklConfig,
    redirect_uri: &str,
    state: &str,
) -> Result<String, SimklError> {
    let client_id = require_client_id(config)?;
    if redirect_uri.trim().is_empty() {
        return Err(SimklError::InvalidArgument(
            "redirect_uri must not be empty".into(),
        ));
    }

    let mut url = Url::parse(&config.oauth_authorize_url).map_err(|err| {
        SimklError::FailedPrecondition(format!("invalid oauth_authorize_url: {err}"))
    })?;
    {
        let mut pairs = url.query_pairs_mut();
        pairs.append_pair("response_type", "code");
        pairs.append_pair("client_id", client_id);
        pairs.append_pair("redirect_uri", redirect_uri);
        if !state.trim().is_empty() {
            pairs.append_pair("state", state);
        }
    }
    Ok(url.into())
}

/// Exchange a Simkl OAuth 2.0 authorization code for an access token.
pub async fn exchange_oauth_code(
    client: &reqwest::Client,
    config: &SimklConfig,
    code: &str,
    redirect_uri: &str,
) -> Result<SimklOAuthTokenResponse, SimklError> {
    let client_id = require_client_id(config)?;
    let client_secret = config.client_secret.as_ref().ok_or_else(|| {
        SimklError::FailedPrecondition(
            "SIMKL_CLIENT_SECRET_FILE must be configured for OAuth token exchange".into(),
        )
    })?;
    if code.trim().is_empty() {
        return Err(SimklError::InvalidArgument("code must not be empty".into()));
    }
    if redirect_uri.trim().is_empty() {
        return Err(SimklError::InvalidArgument(
            "redirect_uri must not be empty".into(),
        ));
    }

    let token_url = config.effective_oauth_token_url();
    let response = client
        .post(&token_url)
        .header(reqwest::header::ACCEPT, "application/json")
        .json(&json!({
            "code": code,
            "client_id": client_id,
            "client_secret": client_secret.expose(),
            "redirect_uri": redirect_uri,
            "grant_type": "authorization_code",
        }))
        .send()
        .await
        .map_err(|err| SimklError::Upstream(format!("Simkl OAuth token exchange failed: {err}")))?;

    let status = response.status();
    if status.as_u16() == 400 || status.as_u16() == 401 {
        return Err(SimklError::Unauthenticated(format!(
            "Simkl OAuth token exchange rejected (HTTP {})",
            status.as_u16()
        )));
    }
    if status.as_u16() == 429 {
        return Err(SimklError::RateLimited(
            "Simkl OAuth token endpoint rate limited".into(),
        ));
    }
    if !status.is_success() {
        return Err(SimklError::Upstream(format!(
            "Simkl OAuth token endpoint returned HTTP {}",
            status.as_u16()
        )));
    }

    response
        .json::<SimklOAuthTokenResponse>()
        .await
        .map_err(|err| SimklError::Upstream(format!("invalid Simkl OAuth token JSON: {err}")))
}

/// Best-effort lookup of the Simkl user's display handle via `POST /users/settings`.
pub async fn fetch_user_handle(
    client: &reqwest::Client,
    config: &SimklConfig,
    access_token: &str,
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Option<String> {
    let client_id = config
        .client_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let url = format!("{}/users/settings", config.api_base.trim_end_matches('/'));
    let response = client
        .post(&url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header("simkl-api-key", client_id)
        .bearer_auth(access_token)
        .send()
        .await
        .ok()?;

    record_rate_limit(response.headers(), rate_limit).await;
    if !response.status().is_success() {
        return None;
    }

    let settings: SimklUserSettingsResponse = response.json().await.ok()?;
    if let Some(name) = settings
        .user
        .and_then(|u| u.name)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
    {
        return Some(name);
    }
    settings
        .account
        .and_then(|a| a.id)
        .and_then(|id| id.as_id_string())
}

/// Map a Simkl status string into Suyori's canonical [`WatchStatus`].
pub fn simkl_status_to_watch_status(status: Option<&str>) -> WatchStatus {
    match status.unwrap_or_default().to_ascii_lowercase().as_str() {
        "watching" => WatchStatus::WATCH_STATUS_WATCHING,
        "hold" => WatchStatus::WATCH_STATUS_PAUSED,
        "completed" => WatchStatus::WATCH_STATUS_COMPLETED,
        "plantowatch" => WatchStatus::WATCH_STATUS_PLAN_TO_WATCH,
        "dropped" => WatchStatus::WATCH_STATUS_DROPPED,
        _ => WatchStatus::WATCH_STATUS_UNSPECIFIED,
    }
}

/// Map Suyori's canonical [`WatchStatus`] into Simkl's native status string.
///
/// Explicitly returns `None` for `WATCH_STATUS_REWATCHING` because Simkl has no native
/// rewatching list status.
pub fn watch_status_to_simkl(status: WatchStatus) -> Option<&'static str> {
    match status {
        WatchStatus::WATCH_STATUS_WATCHING => Some("watching"),
        WatchStatus::WATCH_STATUS_PAUSED => Some("hold"),
        WatchStatus::WATCH_STATUS_COMPLETED => Some("completed"),
        WatchStatus::WATCH_STATUS_PLAN_TO_WATCH => Some("plantowatch"),
        WatchStatus::WATCH_STATUS_DROPPED => Some("dropped"),
        WatchStatus::WATCH_STATUS_REWATCHING | WatchStatus::WATCH_STATUS_UNSPECIFIED => None,
    }
}

/// Scale a Simkl 1..=10 user rating into Suyori's normalized 0..=100 score.
pub fn simkl_rating_to_normalized(rating: Option<u32>) -> Option<u32> {
    match rating {
        Some(r) if (1..=10).contains(&r) => Some(r * 10),
        _ => None,
    }
}

/// Scale Suyori's normalized 0..=100 score into Simkl's 1..=10 integer rating.
pub fn normalized_score_to_simkl_rating(score_normalized: u32) -> Option<u32> {
    if score_normalized == 0 {
        return None;
    }
    let clamped = score_normalized.min(100);
    let scaled = ((clamped as f32) / 10.0).round() as u32;
    Some(scaled.clamp(1, 10))
}

fn map_item_to_proto(
    item: &SimklListItem,
    domain: SimklDomain,
) -> Option<(RemoteLibraryEntry, Option<String>)> {
    let media = match domain {
        SimklDomain::Movie => item.movie.as_ref().or(item.show.as_ref())?,
        SimklDomain::Anime | SimklDomain::Show => item.show.as_ref().or(item.movie.as_ref())?,
    };

    let (provider, value) = primary_external_id(&media.ids)?;
    let status = simkl_status_to_watch_status(item.status.as_deref());
    let progress_count = match domain {
        SimklDomain::Movie => u32::from(status == WatchStatus::WATCH_STATUS_COMPLETED),
        SimklDomain::Anime | SimklDomain::Show => item.watched_episodes_count.unwrap_or(0),
    };

    let latest = latest_iso_timestamp(
        [
            item.last_watched_at.as_deref(),
            item.user_rated_at.as_deref(),
            item.added_to_watchlist_at.as_deref(),
        ]
        .into_iter()
        .flatten(),
    );
    let (updated_at, latest_raw) = match latest {
        Some((dt, raw)) => (
            MessageField::some(Timestamp {
                seconds: dt.unix_timestamp(),
                nanos: 0,
                ..Default::default()
            }),
            Some(raw),
        ),
        None => (MessageField::none(), None),
    };

    let completed_at = if status == WatchStatus::WATCH_STATUS_COMPLETED {
        item.last_watched_at
            .as_deref()
            .and_then(parse_iso_timestamp)
            .map(|dt| Timestamp {
                seconds: dt.unix_timestamp(),
                nanos: 0,
                ..Default::default()
            })
            .map(MessageField::some)
            .unwrap_or_else(MessageField::none)
    } else {
        MessageField::none()
    };

    let entry = RemoteLibraryEntry {
        external_id: MessageField::some(ExternalId {
            provider: provider.to_owned(),
            domain: EnumValue::from(domain.to_proto()),
            value: value.clone(),
            confidence: 1.0,
            source_plugin_id: PLUGIN_ID.to_owned(),
            ..Default::default()
        }),
        status: EnumValue::from(status),
        progress_count,
        watched_episodes: Vec::new(),
        rewatch_count: 0,
        score_normalized: simkl_rating_to_normalized(item.user_rating),
        started_at: MessageField::none(),
        completed_at,
        updated_at,
        notes: String::new(),
        is_private: false,
        custom_lists: Vec::new(),
        remote_entry_id: value,
        ..Default::default()
    };

    Some((entry, latest_raw))
}

fn primary_external_id(ids: &SimklIds) -> Option<(&'static str, String)> {
    let candidates = [
        (SIMKL_PROVIDER, ids.simkl.as_ref()),
        ("mal", ids.mal.as_ref()),
        ("anilist", ids.anilist.as_ref()),
        ("anidb", ids.anidb.as_ref()),
        ("imdb", ids.imdb.as_ref()),
        ("tmdb", ids.tmdb.as_ref()),
        ("tvdb", ids.tvdb.as_ref()),
    ];
    for (provider, maybe_id) in candidates {
        if let Some(id) = maybe_id.and_then(FlexibleId::as_id_string) {
            return Some((provider, id));
        }
    }
    None
}

fn external_id_to_simkl_ids(ext: &ExternalId) -> Option<Value> {
    let trimmed = ext.value.trim();
    if trimmed.is_empty() {
        return None;
    }

    let key = match ext.provider.trim().to_ascii_lowercase().as_str() {
        "simkl" | "simkl_id" => "simkl",
        "imdb" | "imdb_id" => "imdb",
        "tmdb" | "tmdb_id" | "themoviedb" => "tmdb",
        "tvdb" | "tvdb_id" | "thetvdb" => "tvdb",
        "mal" | "mal_id" | "myanimelist" => "mal",
        "anilist" | "anilist_id" => "anilist",
        "anidb" | "anidb_id" => "anidb",
        _ => return None,
    };

    let val = if key == "simkl" {
        if let Ok(num) = trimmed.parse::<i64>() {
            Value::from(num)
        } else {
            Value::from(trimmed.to_owned())
        }
    } else {
        Value::from(trimmed.to_owned())
    };

    let mut map = Map::new();
    map.insert(key.to_owned(), val);
    Some(Value::Object(map))
}

fn collect_not_found_ids(not_found: Option<&SimklNotFound>, out: &mut BTreeSet<String>) {
    let Some(nf) = not_found else {
        return;
    };
    for media in nf.shows.iter().chain(nf.movies.iter()) {
        for maybe_id in [
            media.ids.simkl.as_ref(),
            media.ids.mal.as_ref(),
            media.ids.anilist.as_ref(),
            media.ids.anidb.as_ref(),
            media.ids.imdb.as_ref(),
            media.ids.tmdb.as_ref(),
            media.ids.tvdb.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            if let Some(id) = maybe_id.as_id_string() {
                out.insert(id);
            }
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

async fn decode_json_response<T: for<'de> Deserialize<'de>>(
    response: reqwest::Response,
    endpoint: &str,
) -> Result<T, SimklError> {
    check_http_status(response.status(), endpoint)?;
    response
        .json::<T>()
        .await
        .map_err(|err| SimklError::Upstream(format!("invalid JSON from Simkl {endpoint}: {err}")))
}

async fn decode_optional_json_response<T: for<'de> Deserialize<'de> + Default>(
    response: reqwest::Response,
    endpoint: &str,
) -> Result<T, SimklError> {
    check_http_status(response.status(), endpoint)?;
    let bytes = response.bytes().await.map_err(|err| {
        SimklError::Upstream(format!("failed to read Simkl {endpoint} body: {err}"))
    })?;
    if bytes.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(&bytes)
        .map_err(|err| SimklError::Upstream(format!("invalid JSON from Simkl {endpoint}: {err}")))
}

fn check_http_status(status: reqwest::StatusCode, endpoint: &str) -> Result<(), SimklError> {
    if status.is_success() {
        return Ok(());
    }
    match status.as_u16() {
        401 | 403 => Err(SimklError::Unauthenticated(format!(
            "Simkl {endpoint} rejected credentials (HTTP {})",
            status.as_u16()
        ))),
        429 => Err(SimklError::RateLimited(format!(
            "Simkl {endpoint} rate limited (HTTP 429)"
        ))),
        code => Err(SimklError::Upstream(format!(
            "Simkl {endpoint} returned HTTP {code}"
        ))),
    }
}

/// Normalize a delta cursor (RFC 3339 string or Unix epoch seconds) to RFC 3339 for `date_from`.
pub fn normalize_cursor_to_rfc3339(cursor: &str) -> Result<String, SimklError> {
    let trimmed = cursor.trim();
    if let Ok(dt) = OffsetDateTime::parse(trimmed, &Rfc3339) {
        return dt.format(&Rfc3339).map_err(|err| {
            SimklError::InvalidArgument(format!("failed to format cursor timestamp: {err}"))
        });
    }
    if let Ok(secs) = trimmed.parse::<i64>()
        && let Ok(dt) = OffsetDateTime::from_unix_timestamp(secs)
    {
        return dt.format(&Rfc3339).map_err(|err| {
            SimklError::InvalidArgument(format!("failed to format cursor timestamp: {err}"))
        });
    }
    Err(SimklError::InvalidArgument(format!(
        "invalid since_cursor `{cursor}`: expected RFC 3339 timestamp or Unix epoch seconds"
    )))
}

fn parse_iso_timestamp(raw: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(raw.trim(), &Rfc3339).ok()
}

fn latest_iso_timestamp<'a>(
    candidates: impl Iterator<Item = &'a str>,
) -> Option<(OffsetDateTime, String)> {
    let mut best: Option<(OffsetDateTime, String)> = None;
    for raw in candidates {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(dt) = parse_iso_timestamp(trimmed) {
            let replace = match &best {
                Some((best_dt, _)) => dt > *best_dt,
                None => true,
            };
            if replace {
                best = Some((dt, trimmed.to_owned()));
            }
        }
    }
    best
}

async fn record_rate_limit(
    headers: &reqwest::header::HeaderMap,
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) {
    if let Some(snapshot) = parse_rate_limit_headers(headers) {
        *rate_limit.write().await = Some(snapshot);
    }
}

fn parse_rate_limit_headers(headers: &reqwest::header::HeaderMap) -> Option<RateLimitSnapshot> {
    let limit = header_u32(headers, "x-ratelimit-limit")?;
    let remaining = header_u32(headers, "x-ratelimit-remaining").unwrap_or(0);
    let reset_at = if let Some(epoch_secs) = header_i64(headers, "x-ratelimit-reset") {
        Some(Timestamp {
            seconds: epoch_secs,
            nanos: 0,
            ..Default::default()
        })
    } else if let Some(retry_after) = header_u64(headers, "retry-after") {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        Some(Timestamp {
            seconds: i64::try_from(now.saturating_add(retry_after)).unwrap_or(i64::MAX),
            nanos: 0,
            ..Default::default()
        })
    } else {
        None
    };

    Some(RateLimitSnapshot {
        limit,
        remaining,
        reset_at,
    })
}

fn header_u32(headers: &reqwest::header::HeaderMap, name: &str) -> Option<u32> {
    headers.get(name)?.to_str().ok()?.trim().parse().ok()
}

fn header_u64(headers: &reqwest::header::HeaderMap, name: &str) -> Option<u64> {
    headers.get(name)?.to_str().ok()?.trim().parse().ok()
}

fn header_i64(headers: &reqwest::header::HeaderMap, name: &str) -> Option<i64> {
    headers.get(name)?.to_str().ok()?.trim().parse().ok()
}
