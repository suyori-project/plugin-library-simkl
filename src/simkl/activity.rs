//! Extract activity timestamps before reading data so concurrent changes cannot be skipped.

use super::{
    EnumValue, MediaDomain, Method, RateLimitSnapshot, RwLock, Session, SimklConfig, SimklDomain,
    SimklError, decode_json_response,
};
use serde::Deserialize;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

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

impl SimklActivitiesResponse {
    fn section(&self, domain: SimklDomain) -> Option<&SimklActivityDomain> {
        match domain {
            SimklDomain::Anime => self.anime.as_ref(),
            SimklDomain::Show => self.tv_shows.as_ref(),
            SimklDomain::Movie => self.movies.as_ref(),
        }
    }

    fn watermark(&self, domains: &[SimklDomain]) -> String {
        let stamps = domains
            .iter()
            .filter_map(|d| self.section(*d)?.latest_timestamp());
        stamps
            .max_by_key(|(time, _)| *time)
            .map(|(_, raw)| raw)
            .unwrap_or_default()
    }
}

async fn activities(session: &Session<'_>) -> Result<SimklActivitiesResponse, SimklError> {
    let path = "/sync/activities";
    let res = session.send(session.request(Method::GET, path)?).await?;
    let body: SimklActivitiesResponse = decode_json_response(res, path).await?;
    if body.anime.is_none() && body.tv_shows.is_none() && body.movies.is_none() {
        return Err(SimklError::Upstream(
            "missing Simkl library activities".into(),
        ));
    }
    Ok(body)
}

/// Fetch user activity timestamps from `GET /sync/activities`, scoped to requested domains.
pub async fn fetch_activity_watermark(
    client: &reqwest::Client,
    config: &SimklConfig,
    access_token: &str,
    domains: &[EnumValue<MediaDomain>],
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<String, SimklError> {
    let filters = domains
        .iter()
        .copied()
        .map(SimklDomain::from_proto)
        .collect::<Result<Vec<_>, _>>()?;
    let session = Session::new(client, config, access_token, rate_limit)?;
    let response = activities(&session).await?;
    if filters.is_empty() {
        let latest =
            response.watermark(&[SimklDomain::Anime, SimklDomain::Show, SimklDomain::Movie]);
        Ok(latest_iso_timestamp(
            [Some(latest.as_str()), response.all.as_deref()]
                .into_iter()
                .flatten(),
        )
        .map(|(_, stamp)| stamp)
        .unwrap_or_default())
    } else {
        Ok(response.watermark(&filters))
    }
}

pub(super) struct Changes {
    pub watermark: String,
    pub removed: bool,
    pub rated: bool,
}

pub(super) async fn changes(
    session: &Session<'_>,
    domain: SimklDomain,
    since: Option<&str>,
) -> Result<Changes, SimklError> {
    let activities = activities(session).await?;
    let section = activities
        .section(domain)
        .ok_or_else(|| SimklError::Upstream("missing requested Simkl activity section".into()))?;
    let previous = since.and_then(parse_iso_timestamp);
    let advanced = |stamp: Option<&str>| -> Result<bool, SimklError> {
        let Some(stamp) = stamp else { return Ok(false) };
        let current = parse_iso_timestamp(stamp)
            .ok_or_else(|| SimklError::Upstream("malformed Simkl activity timestamp".into()))?;
        Ok(Some(current) > previous)
    };
    let watermark = activities.watermark(&[domain]);
    let current = parse_iso_timestamp(&watermark);
    if current < previous {
        return Err(SimklError::Upstream(
            "Simkl activity watermark moved backwards".into(),
        ));
    }
    Ok(Changes {
        watermark,
        removed: advanced(section.removed_from_list.as_deref())?,
        rated: advanced(section.rated_at.as_deref())?,
    })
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
    Err(SimklError::InvalidArgument(
        "expected RFC 3339 timestamp or Unix epoch seconds".into(),
    ))
}

pub(super) fn parse_iso_timestamp(raw: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(raw.trim(), &Rfc3339).ok()
}

pub(super) fn latest_iso_timestamp<'a>(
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
