//! All-items and ratings are separate streams. Never advance a cursor on a partial pull.

use super::entries::{SimklListItem, map_item_to_proto};
use super::{
    Client, Method, RateLimitSnapshot, RwLock, Session, SimklDomain, SimklError, activity,
    decode_json_response,
};
use crate::SimklConfig;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use suyori_contracts::suyori::plugin::v1::RemoteLibraryEntry;

type Entries = BTreeMap<(String, String), RemoteLibraryEntry>;

enum Pull {
    Entries(Entries),
    TooMany,
}

struct Query<'a> {
    domain: SimklDomain,
    since: Option<&'a str>,
    ratings: bool,
}

impl Query<'_> {
    async fn request(
        &self,
        session: &Session<'_>,
        status: Option<&str>,
    ) -> Result<Pull, SimklError> {
        let endpoint = if self.ratings { "ratings" } else { "all-items" };
        let key = self.domain.all_items_segment();
        let mut path = format!("/sync/{endpoint}/{key}");
        if let Some(status) = status {
            path.push('/');
            path.push_str(status);
        }
        let mut request = session.request(Method::GET, &path)?;
        if self.domain != SimklDomain::Movie {
            request = request.query(&[
                ("extended", "full"),
                ("include_all_episodes", "original"),
                ("episode_watched_at", "yes"),
            ]);
        }
        if let Some(cursor) = self.since {
            request = request.query(&[("date_from", cursor)]);
        }
        let response = session.send(request).await?;
        if response.status() == reqwest::StatusCode::BAD_REQUEST {
            if response
                .json::<Value>()
                .await
                .ok()
                .as_ref()
                .and_then(|v| v["error"].as_str())
                == Some("max_items")
            {
                return Ok(Pull::TooMany);
            }
            return Err(SimklError::InvalidArgument(
                "Simkl rejected the requested library query".into(),
            ));
        }
        if response.status() == reqwest::StatusCode::NO_CONTENT && self.since.is_some() {
            return Ok(Pull::Entries(Entries::new()));
        }
        if response.status() == reqwest::StatusCode::PARTIAL_CONTENT {
            return Err(incomplete());
        }
        let mut body: Map<String, Value> = decode_json_response(response, &path).await?;
        // Simkl sends {} for an empty list. A malformed or error envelope must
        // never produce an authoritative empty snapshot.
        if body.is_empty() {
            return Ok(Pull::Entries(Entries::new()));
        }
        if body.contains_key("error") || body.contains_key("errors") {
            return Err(incomplete());
        }
        let items: Vec<SimklListItem> =
            serde_json::from_value(body.remove(key).ok_or_else(incomplete)?)
                .map_err(|_| incomplete())?;
        let mut entries = Entries::new();
        for item in items {
            let entry = map_item_to_proto(item, self.domain)?;
            if self.ratings && !entry.clear_score && entry.score_normalized.is_none() {
                return Err(incomplete());
            }
            let ext = entry.external_id.as_option().ok_or_else(incomplete)?;
            if entries
                .insert((ext.provider.clone(), ext.value.clone()), entry)
                .is_some()
            {
                return Err(incomplete());
            }
        }
        Ok(Pull::Entries(entries))
    }

    async fn fetch(&self, session: &Session<'_>, watermark: &str) -> Result<Entries, SimklError> {
        if let Pull::Entries(entries) = self.request(session, None).await? {
            return Ok(entries);
        }
        if self.ratings {
            // Splitting ratings by score would omit removals with a null score.
            return Err(incomplete());
        }
        let statuses: &[&str] = if self.domain == SimklDomain::Movie {
            &["plantowatch", "completed", "dropped"]
        } else {
            &["plantowatch", "watching", "hold", "completed", "dropped"]
        };
        let mut entries = Entries::new();
        for status in statuses {
            let Pull::Entries(batch) = self.request(session, Some(status)).await? else {
                return Err(incomplete());
            };
            for (id, entry) in batch {
                if entries.insert(id, entry).is_some() {
                    return Err(incomplete());
                }
            }
        }
        // Status buckets are read separately. A move between requests can make
        // a title absent from both. Require a stable watermark for the split.
        if activity::changes(session, self.domain, self.since)
            .await?
            .watermark
            != watermark
        {
            return Err(incomplete());
        }
        Ok(entries)
    }
}

fn incomplete() -> SimklError {
    SimklError::Upstream("incomplete Simkl library response".into())
}

/// Fetch one Simkl domain with its pre-read activity watermark.
pub async fn fetch_domain_entries(
    client: &Client,
    config: &SimklConfig,
    access_token: &str,
    domain: SimklDomain,
    date_from: Option<&str>,
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<(Vec<RemoteLibraryEntry>, String), SimklError> {
    let session = Session::new(client, config, access_token, rate_limit)?;
    let cursor = date_from
        .map(activity::normalize_cursor_to_rfc3339)
        .transpose()?;
    let activity = activity::changes(&session, domain, cursor.as_deref()).await?;
    let entries = Query {
        domain,
        since: cursor.as_deref(),
        ratings: false,
    }
    .fetch(&session, &activity.watermark)
    .await?;
    Ok((entries.into_values().collect(), activity.watermark))
}

pub(crate) struct Delta {
    pub entries: Vec<RemoteLibraryEntry>,
    pub cursor: String,
    pub full: bool,
}

pub(crate) async fn fetch_delta(
    client: &Client,
    config: &SimklConfig,
    access_token: &str,
    domain: SimklDomain,
    cursor: &str,
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<Delta, SimklError> {
    let session = Session::new(client, config, access_token, rate_limit)?;
    let previous = if cursor.trim().is_empty() {
        None
    } else {
        Some(activity::normalize_cursor_to_rfc3339(cursor)?)
    };
    let changes = activity::changes(&session, domain, previous.as_deref()).await?;
    let full = previous.is_none() || changes.removed;
    let cursor = changes.watermark;
    if !full && previous.as_ref() == Some(&cursor) {
        return Ok(Delta {
            entries: Vec::new(),
            cursor,
            full: false,
        });
    }
    let since = if full { None } else { previous.as_deref() };
    let mut entries = Query {
        domain,
        since,
        ratings: false,
    }
    .fetch(&session, &cursor)
    .await?;
    if !full && changes.rated {
        let ratings = Query {
            domain,
            since,
            ratings: true,
        }
        .fetch(&session, &cursor)
        .await?;
        entries.extend(ratings);
    }
    Ok(Delta {
        entries: entries.into_values().collect(),
        cursor,
        full,
    })
}
