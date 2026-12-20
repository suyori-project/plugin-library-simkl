use super::entries::FlexibleId;
use super::{
    Method, RateLimitSnapshot, RwLock, Session, SimklConfig, SimklError, require_client_id,
};
use serde::Deserialize;
use serde_json::json;
use url::Url;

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
#[derive(Deserialize)]
pub struct SimklOAuthTokenResponse {
    /// Bearer access token issued by Simkl.
    pub access_token: String,
    /// Optional token scope.
    #[serde(default)]
    pub scope: Option<String>,
}

/// Build a Simkl OAuth 2.0 authorization URL.
pub fn build_oauth_authorize_url(
    config: &SimklConfig,
    redirect_uri: &str,
    state: &str,
) -> Result<String, SimklError> {
    let client_id = require_client_id(config)?;
    if state.trim().is_empty() {
        return Err(SimklError::InvalidArgument(
            "state must not be empty".into(),
        ));
    }
    if config.client_secret.is_none() {
        return Err(SimklError::FailedPrecondition(
            "Simkl OAuth client secret is not configured".into(),
        ));
    }
    config
        .validate_urls()
        .map_err(|e| SimklError::FailedPrecondition(e.to_string()))?;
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
        pairs.append_pair("state", state);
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
        .map_err(|_| SimklError::Upstream("Simkl OAuth token exchange failed".into()))?;

    super::rate::check_backoff(&response)?;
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

    let token = response
        .json::<SimklOAuthTokenResponse>()
        .await
        .map_err(|_| SimklError::Upstream("invalid Simkl OAuth token JSON".into()))?;
    if token.access_token.trim().is_empty() {
        return Err(SimklError::Upstream("empty OAuth token response".into()));
    }
    Ok(token)
}
/// Best-effort lookup of the Simkl user's display handle via `GET /users/settings`.
pub async fn fetch_user_handle(
    client: &reqwest::Client,
    config: &SimklConfig,
    access_token: &str,
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Option<String> {
    let session = Session::new(client, config, access_token, rate_limit).ok()?;
    let request = session.request(Method::GET, "/users/settings").ok()?;
    let response = session.send(request).await.ok()?;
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
