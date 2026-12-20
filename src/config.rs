//! Configuration loading for `suyori-plugin-library-simkl`.

use std::env;
use std::time::Duration;

use suyori_plugin_sdk::{SecretString, read_secret_file};
use thiserror::Error;
use url::Url;

/// Default Simkl REST API base URL.
pub const DEFAULT_API_BASE: &str = "https://api.simkl.com";
/// Default Simkl OAuth 2.0 authorization URL.
pub const DEFAULT_OAUTH_AUTHORIZE_URL: &str = "https://simkl.com/oauth/authorize";
/// Default outbound HTTP timeout in milliseconds.
pub const DEFAULT_TIMEOUT_MS: u64 = 10_000;

/// Environment variable overriding the Simkl REST API base URL.
pub const ENV_SIMKL_API_BASE: &str = "SIMKL_API_BASE";
/// Environment variable overriding the Simkl OAuth authorization URL.
pub const ENV_SIMKL_OAUTH_AUTHORIZE_URL: &str = "SIMKL_OAUTH_AUTHORIZE_URL";
/// Environment variable overriding the Simkl OAuth token URL.
pub const ENV_SIMKL_OAUTH_TOKEN_URL: &str = "SIMKL_OAUTH_TOKEN_URL";
/// Environment variable configuring the Simkl client ID (`simkl-api-key`).
pub const ENV_SIMKL_CLIENT_ID: &str = "SIMKL_CLIENT_ID";
/// Environment variable specifying the `file://` path to the Simkl OAuth client secret.
pub const ENV_SIMKL_CLIENT_SECRET_FILE: &str = "SIMKL_CLIENT_SECRET_FILE";
/// Environment variable configuring outbound HTTP timeout in milliseconds.
pub const ENV_SIMKL_TIMEOUT_MS: &str = "SIMKL_TIMEOUT_MS";

/// Errors raised while loading or validating [`SimklConfig`].
#[derive(Debug, Error)]
pub enum SimklConfigError {
    /// Configured URL is invalid or uses an unsupported scheme.
    #[error("invalid URL for `{field}`: {reason}")]
    InvalidUrl {
        /// Configuration field name.
        field: &'static str,
        /// Safe diagnostic description.
        reason: String,
    },

    /// Failed to read a secret file via `suyori_plugin_sdk::read_secret_file`.
    #[error("secret load failure for `{field}`: {source}")]
    SecretRead {
        /// Configuration field name.
        field: &'static str,
        /// Underlying SDK error (redacted).
        #[source]
        source: suyori_plugin_sdk::SdkError,
    },

    /// Integer environment variable could not be parsed.
    #[error("invalid integer for `{field}`: {reason}")]
    InvalidInteger {
        /// Configuration field name.
        field: &'static str,
        /// Parse failure reason.
        reason: String,
    },
}

/// Runtime configuration for `suyori-plugin-library-simkl`.
#[derive(Debug, Clone)]
pub struct SimklConfig {
    /// Simkl REST API base URL (without trailing slash).
    pub api_base: String,
    /// Simkl OAuth 2.0 authorization URL.
    pub oauth_authorize_url: String,
    /// Optional explicit Simkl OAuth 2.0 token URL (defaults to `{api_base}/oauth/token`).
    pub oauth_token_url: Option<String>,
    /// Optional Simkl application client ID (used for `simkl-api-key` and OAuth).
    pub client_id: Option<String>,
    /// Optional Simkl OAuth client secret loaded from a secret file.
    pub client_secret: Option<SecretString>,
    /// Outbound HTTP timeout.
    pub request_timeout: Duration,
}

impl Default for SimklConfig {
    fn default() -> Self {
        Self {
            api_base: DEFAULT_API_BASE.to_owned(),
            oauth_authorize_url: DEFAULT_OAUTH_AUTHORIZE_URL.to_owned(),
            oauth_token_url: None,
            client_id: None,
            client_secret: None,
            request_timeout: Duration::from_millis(DEFAULT_TIMEOUT_MS),
        }
    }
}

impl SimklConfig {
    /// Construct a configuration pointing at a custom Simkl API base URL.
    pub fn with_api_base(mut self, url: impl Into<String>) -> Self {
        self.api_base = url.into().trim_end_matches('/').to_owned();
        self
    }

    /// Override the OAuth authorization URL.
    pub fn with_oauth_authorize_url(mut self, url: impl Into<String>) -> Self {
        self.oauth_authorize_url = url.into();
        self
    }

    /// Override the OAuth token exchange URL.
    pub fn with_oauth_token_url(mut self, url: impl Into<String>) -> Self {
        self.oauth_token_url = Some(url.into());
        self
    }

    /// Set the Simkl client ID (`simkl-api-key`).
    pub fn with_client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = Some(client_id.into());
        self
    }

    /// Load the Simkl OAuth client secret from a `file://` URI or local path.
    pub fn with_client_secret_file(mut self, uri_or_path: &str) -> Result<Self, SimklConfigError> {
        let secret =
            read_secret_file(uri_or_path).map_err(|source| SimklConfigError::SecretRead {
                field: ENV_SIMKL_CLIENT_SECRET_FILE,
                source,
            })?;
        self.client_secret = Some(secret);
        Ok(self)
    }

    /// Set the outbound HTTP request timeout.
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Resolve the effective OAuth token URL (`{api_base}/oauth/token` unless explicitly overridden).
    pub fn effective_oauth_token_url(&self) -> String {
        match &self.oauth_token_url {
            Some(url) => url.clone(),
            None => format!("{}/oauth/token", self.api_base.trim_end_matches('/')),
        }
    }

    /// Load configuration from environment variables and `file://` secret paths.
    pub fn from_env() -> Result<Self, SimklConfigError> {
        let mut cfg = Self::default();

        if let Some(url) = non_empty_env(ENV_SIMKL_API_BASE) {
            cfg.api_base = url.trim_end_matches('/').to_owned();
        }
        if let Some(url) = non_empty_env(ENV_SIMKL_OAUTH_AUTHORIZE_URL) {
            cfg.oauth_authorize_url = url;
        }
        if let Some(url) = non_empty_env(ENV_SIMKL_OAUTH_TOKEN_URL) {
            cfg.oauth_token_url = Some(url);
        }
        if let Some(client_id) = non_empty_env(ENV_SIMKL_CLIENT_ID) {
            cfg.client_id = Some(client_id);
        }
        if let Some(secret_path) = non_empty_env(ENV_SIMKL_CLIENT_SECRET_FILE) {
            cfg = cfg.with_client_secret_file(&secret_path)?;
        }
        if let Some(raw_timeout) = non_empty_env(ENV_SIMKL_TIMEOUT_MS) {
            let ms: u64 = raw_timeout
                .parse()
                .map_err(|err| SimklConfigError::InvalidInteger {
                    field: ENV_SIMKL_TIMEOUT_MS,
                    reason: format!("{err}"),
                })?;
            if ms == 0 {
                return Err(SimklConfigError::InvalidInteger {
                    field: ENV_SIMKL_TIMEOUT_MS,
                    reason: "must be greater than zero".into(),
                });
            }
            cfg.request_timeout = Duration::from_millis(ms);
        }

        cfg.validate_urls()?;
        Ok(cfg)
    }

    /// Validate all configured endpoint URLs.
    pub fn validate_urls(&self) -> Result<(), SimklConfigError> {
        validate_http_url(ENV_SIMKL_API_BASE, &self.api_base)?;
        validate_http_url(ENV_SIMKL_OAUTH_AUTHORIZE_URL, &self.oauth_authorize_url)?;
        let token_url = self.effective_oauth_token_url();
        validate_http_url(ENV_SIMKL_OAUTH_TOKEN_URL, &token_url)?;
        Ok(())
    }

    /// Extract unique egress host hints for the plugin manifest.
    pub fn egress_hosts(&self) -> Vec<String> {
        let token_url = self.effective_oauth_token_url();
        let mut hosts = Vec::new();
        for raw in [
            self.api_base.as_str(),
            self.oauth_authorize_url.as_str(),
            token_url.as_str(),
        ] {
            if let Ok(parsed) = Url::parse(raw)
                && let Some(host) = parsed.host_str()
                && !hosts.iter().any(|existing| existing == host)
            {
                hosts.push(host.to_owned());
            }
        }
        hosts
    }
}

fn validate_http_url(field: &'static str, raw: &str) -> Result<Url, SimklConfigError> {
    let parsed = Url::parse(raw).map_err(|err| SimklConfigError::InvalidUrl {
        field,
        reason: err.to_string(),
    })?;
    match parsed.scheme() {
        "http" | "https" => {}
        other => {
            return Err(SimklConfigError::InvalidUrl {
                field,
                reason: format!("unsupported scheme `{other}`"),
            });
        }
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(SimklConfigError::InvalidUrl {
            field,
            reason: "endpoint must not contain credentials, a query or a fragment".into(),
        });
    }
    if parsed.host_str().is_none() {
        return Err(SimklConfigError::InvalidUrl {
            field,
            reason: "URL must include a host".into(),
        });
    }
    Ok(parsed)
}

fn non_empty_env(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}
