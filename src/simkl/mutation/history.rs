//! Translate explicit episode references to Simkl's nested history format.

use super::{RemoteLibraryEntry, SimklDomain, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::EpisodeKind;

// Guard against unbounded expansion of malformed count-only input.
const MAX_EPISODES: usize = 10_000;

pub(super) fn history(entry: &RemoteLibraryEntry, domain: SimklDomain) -> Option<Value> {
    if domain == SimklDomain::Movie {
        return (entry.watched_episodes.is_empty() && entry.progress_count == 1).then(|| json!({}));
    }
    if entry.watched_episodes.len() > MAX_EPISODES {
        return None;
    }
    let mut seasons: BTreeMap<u32, BTreeSet<u32>> = BTreeMap::new();
    if entry.watched_episodes.is_empty() {
        // An anime entry has its own contiguous numbering. A Show count
        // cannot be turned into seasons without real episode coordinates.
        if domain != SimklDomain::Anime
            || entry.progress_count == 0
            || entry.progress_count > MAX_EPISODES as u32
        {
            return None;
        }
        seasons.insert(1, (1..=entry.progress_count).collect());
    }
    for episode in &entry.watched_episodes {
        let special = match episode.kind {
            EnumValue::Known(EpisodeKind::EPISODE_KIND_SPECIAL) => true,
            EnumValue::Known(
                EpisodeKind::EPISODE_KIND_UNSPECIFIED | EpisodeKind::EPISODE_KIND_REGULAR,
            ) => false,
            _ => return None,
        };
        let (season, number) = match domain {
            SimklDomain::Anime if !special && episode.season_number != Some(0) => {
                if episode.season_number.is_some_and(|s| s > 1) && episode.absolute_number.is_none()
                {
                    return None;
                }
                (1, episode.absolute_number.unwrap_or(episode.episode_number))
            }
            _ if special && episode.season_number.is_none() => (0, episode.episode_number),
            _ => (episode.season_number?, episode.episode_number),
        };
        if number == 0 || (special && season != 0) {
            return None;
        }
        seasons.entry(season).or_default().insert(number);
    }
    let seasons = seasons
        .into_iter()
        .map(|(season, episodes)| {
            let episodes: Vec<_> = episodes.into_iter().map(|n| json!({"number":n})).collect();
            json!({"number":season,"episodes":episodes})
        })
        .collect::<Vec<_>>();
    Some(json!({"seasons":seasons}))
}
