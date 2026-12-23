use super::activity::{latest_iso_timestamp, parse_iso_timestamp};
use super::{SIMKL_PROVIDER, SimklDomain, SimklError};
use crate::service::PLUGIN_ID;
use serde::Deserialize;
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::suyori::common::v1::{EpisodeKind, EpisodeRef, ExternalId, WatchStatus};
use suyori_contracts::suyori::plugin::v1::RemoteLibraryEntry;

#[derive(Debug, Deserialize)]
pub(super) struct FlexibleId(Value);

impl FlexibleId {
    pub(super) fn as_id_string(&self) -> Option<String> {
        match &self.0 {
            Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
            Value::Number(n) if n.as_u64().is_some_and(|n| n > 0) => Some(n.to_string()),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
struct WatchedSeason {
    number: u32,
    episodes: Vec<WatchedEpisode>,
}
#[derive(Deserialize)]
struct WatchedEpisode {
    number: u32,
    watched_at: Option<String>,
}

// Serde normally collapses a missing key and JSON null. Simkl uses null
// for an explicit removal. Keep None for absence and reserve zero for clears.
fn read_rating<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
    let value = Option::<u32>::deserialize(deserializer)?.unwrap_or_default();
    if value > 10 {
        return Err(serde::de::Error::custom("Invalid Simkl rating"));
    }
    Ok(Some(value))
}

#[derive(Deserialize)]
pub(super) struct SimklListItem {
    seasons: Option<Vec<WatchedSeason>>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    last_watched_at: Option<String>,
    #[serde(default)]
    user_rated_at: Option<String>,
    #[serde(default)]
    added_to_watchlist_at: Option<String>,
    #[serde(default, deserialize_with = "read_rating")]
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

pub(super) fn map_item_to_proto(
    item: SimklListItem,
    domain: SimklDomain,
) -> Result<RemoteLibraryEntry, SimklError> {
    let invalid = || SimklError::Upstream("malformed Simkl watchlist item".into());
    let media = match domain {
        SimklDomain::Movie => item.movie.as_ref(),
        SimklDomain::Anime | SimklDomain::Show => item.show.as_ref(),
    }
    .ok_or_else(invalid)?;
    let (provider, value) = primary_external_id(&media.ids).ok_or_else(invalid)?;
    let status = simkl_status_to_watch_status(item.status.as_deref());
    if status == WatchStatus::WATCH_STATUS_UNSPECIFIED
        || (domain == SimklDomain::Movie
            && matches!(
                status,
                WatchStatus::WATCH_STATUS_WATCHING | WatchStatus::WATCH_STATUS_PAUSED
            ))
    {
        return Err(invalid());
    }
    let mut coordinates = BTreeSet::new();
    let mut timestamps = vec![
        item.last_watched_at.as_deref(),
        item.user_rated_at.as_deref(),
        item.added_to_watchlist_at.as_deref(),
    ];
    for season in item.seasons.iter().flatten() {
        for episode in &season.episodes {
            if domain == SimklDomain::Movie || episode.number == 0 {
                return Err(invalid());
            }
            coordinates.insert((season.number, episode.number));
            timestamps.push(episode.watched_at.as_deref());
        }
    }
    let watched_episodes: Vec<_> = coordinates
        .into_iter()
        .map(|(season, episode_number)| EpisodeRef {
            kind: EnumValue::from(if season == 0 {
                EpisodeKind::EPISODE_KIND_SPECIAL
            } else {
                EpisodeKind::EPISODE_KIND_REGULAR
            }),
            season_number: Some(season),
            episode_number: Some(episode_number),
            absolute_number: (domain == SimklDomain::Anime && season == 1)
                .then_some(episode_number),
            ..Default::default()
        })
        .collect();
    let progress_count = if domain == SimklDomain::Movie {
        u32::from(status == WatchStatus::WATCH_STATUS_COMPLETED)
    } else {
        item.watched_episodes_count
            .unwrap_or_else(|| u32::try_from(watched_episodes.len()).unwrap_or(u32::MAX))
    };
    let latest = latest_iso_timestamp(timestamps.into_iter().flatten());
    let updated_at = latest
        .map(|(dt, _)| {
            MessageField::some(Timestamp {
                seconds: dt.unix_timestamp(),
                nanos: dt.nanosecond() as i32,
                ..Default::default()
            })
        })
        .unwrap_or_default();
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

    Ok(RemoteLibraryEntry {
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
        watched_episodes,
        rewatch_count: 0,
        score_normalized: simkl_rating_to_normalized(item.user_rating),
        clear_score: item.user_rating == Some(0),
        started_at: MessageField::none(),
        completed_at,
        updated_at,
        notes: String::new(),
        is_private: false,
        custom_lists: Vec::new(),
        remote_entry_id: value,
        ..Default::default()
    })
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

pub(super) fn external_id_to_simkl_ids(ext: &ExternalId) -> Option<Value> {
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

    let val = match key {
        "imdb" | "tvdb" => Value::String(trimmed.to_owned()),
        _ => Value::from(trimmed.parse::<u64>().ok().filter(|value| *value > 0)?),
    };

    let mut map = Map::new();
    map.insert(key.to_owned(), val);
    Some(Value::Object(map))
}
