//! Batch entry mutations. A partial write never acknowledges a rejected item.

mod history;
mod reply;

use super::entries::external_id_to_simkl_ids;
use super::{
    Client, Method, RateLimitSnapshot, RwLock, Session, SimklConfig, SimklDomain, SimklError,
    decode_json_response, normalized_score_to_simkl_rating, watch_status_to_simkl,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::{ExternalId, WatchStatus};
use suyori_contracts::suyori::plugin::v1::RemoteLibraryEntry;

const BATCH_SIZE: usize = 100;

#[derive(Default)]
struct Outcomes {
    failed: BTreeSet<usize>,
    status: BTreeMap<usize, WatchStatus>,
}

#[derive(Clone)]
struct Task {
    index: usize,
    domain: SimklDomain,
    body: Value,
}

impl Task {
    fn key(&self) -> &'static str {
        match self.domain {
            SimklDomain::Anime | SimklDomain::Show => "shows",
            SimklDomain::Movie => "movies",
        }
    }

    fn new(index: usize, ext: &ExternalId) -> Option<Self> {
        let ids = external_id_to_simkl_ids(ext)?;
        let domain = SimklDomain::from_proto(ext.domain).ok()?;
        Some(Self {
            index,
            domain,
            body: json!({"ids":ids}),
        })
    }
}

async fn send(
    session: &Session<'_>,
    path: &str,
    tasks: &[Task],
    outcome: &mut Outcomes,
) -> Result<(), SimklError> {
    for chunk in tasks.chunks(BATCH_SIZE) {
        let mut groups: BTreeMap<_, Vec<&Value>> = BTreeMap::new();
        for task in chunk {
            groups.entry(task.key()).or_default().push(&task.body);
        }
        let request = session.request(Method::POST, path)?.json(&groups);
        let res = session.send(request).await?;
        let result: Value = decode_json_response(res, path).await?;
        reply::apply(chunk, &result, path.ends_with("/remove"), outcome)?;
    }
    Ok(())
}

#[derive(Default)]
struct Writes {
    history: Vec<Task>,
    lists: Vec<Task>,
    ratings: Vec<Task>,
    clear: Vec<Task>,
}

impl Writes {
    fn plan(&mut self, index: usize, entry: &RemoteLibraryEntry) -> Option<()> {
        if entry.clear_notes
            || !entry.notes.is_empty()
            || entry.clear_custom_lists
            || !entry.custom_lists.is_empty()
            || entry.is_private
            || entry.rewatch_count > 0
            || entry
                .score_normalized
                .is_some_and(|score| score > 100 || (entry.clear_score && score > 0))
        {
            return None;
        }
        let mut task = Task::new(index, entry.external_id.as_option()?)?;
        let status = match entry.status {
            EnumValue::Known(WatchStatus::WATCH_STATUS_UNSPECIFIED) => None,
            EnumValue::Known(status) => Some(watch_status_to_simkl(status)?),
            EnumValue::Unknown(_) => return None,
        };
        if task.domain == SimklDomain::Movie && matches!(status, Some("watching" | "hold")) {
            return None;
        }
        let rating = entry
            .score_normalized
            .and_then(normalized_score_to_simkl_rating);
        if entry.progress_count > 0 || !entry.watched_episodes.is_empty() {
            if task.domain == SimklDomain::Movie && status.is_some_and(|s| s != "completed") {
                return None;
            }
            let mut event = history::history(entry, task.domain)?;
            event["ids"] = task.body["ids"].clone();
            if let Some(status) = status {
                event["status"] = json!(status)
            }
            if let Some(rating) = rating {
                event["rating"] = json!(rating)
            }
            self.history.push(Task {
                body: event,
                ..task.clone()
            });
        } else {
            if status.is_none() && entry.score_normalized.is_none() && !entry.clear_score {
                return None;
            }
            if let Some(status) = status {
                let mut list = task.clone();
                list.body["to"] = json!(status);
                self.lists.push(list);
            }
            if let Some(rating) = rating {
                task.body["rating"] = json!(rating);
                self.ratings.push(task.clone());
            }
        }
        if entry.clear_score || entry.score_normalized == Some(0) {
            self.clear.push(task)
        }
        Some(())
    }
}

/// Send episode history, status-only changes and ratings with per-entry acknowledgement.
pub async fn upsert_entries(
    client: &Client,
    config: &SimklConfig,
    access_token: &str,
    entries: &[RemoteLibraryEntry],
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<(Vec<RemoteLibraryEntry>, Vec<String>), SimklError> {
    let session = Session::new(client, config, access_token, rate_limit)?;
    let mut writes = Writes::default();
    let mut outcome = Outcomes::default();

    for (index, entry) in entries.iter().enumerate() {
        if writes.plan(index, entry).is_none() {
            outcome.failed.insert(index);
        }
    }

    send(&session, "/sync/history", &writes.history, &mut outcome).await?;
    send(&session, "/sync/add-to-list", &writes.lists, &mut outcome).await?;
    for (path, tasks) in [
        ("/sync/ratings", &mut writes.ratings),
        ("/sync/ratings/remove", &mut writes.clear),
    ] {
        tasks.retain(|t| !outcome.failed.contains(&t.index));
        send(&session, path, tasks, &mut outcome).await?;
    }

    let mut saved = Vec::new();
    let mut failed = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        if outcome.failed.contains(&index) {
            failed.push(
                entry
                    .external_id
                    .as_option()
                    .map(|e| e.value.clone())
                    .unwrap_or_default(),
            );
            continue;
        }
        let mut stored = entry.clone();
        if let Some(&status) = outcome.status.get(&index) {
            stored.status = status.into();
        }
        stored.clear_score = entry.clear_score || entry.score_normalized == Some(0);
        stored.score_normalized = entry
            .score_normalized
            .and_then(normalized_score_to_simkl_rating)
            .map(|n| n * 10);
        saved.push(stored);
    }
    Ok((saved, failed))
}

/// Remove ratings and history. Only acknowledge IDs accepted by both endpoints.
pub async fn delete_entries(
    client: &Client,
    config: &SimklConfig,
    access_token: &str,
    external_ids: &[ExternalId],
    rate_limit: &RwLock<Option<RateLimitSnapshot>>,
) -> Result<Vec<String>, SimklError> {
    let session = Session::new(client, config, access_token, rate_limit)?;
    let tasks = external_ids
        .iter()
        .enumerate()
        .map(|(index, id)| {
            Task::new(index, id).ok_or_else(|| {
                SimklError::InvalidArgument("unsupported external ID for Simkl delete".into())
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut outcome = Outcomes::default();
    send(&session, "/sync/ratings/remove", &tasks, &mut outcome).await?;
    send(&session, "/sync/history/remove", &tasks, &mut outcome).await?;
    Ok(external_ids
        .iter()
        .enumerate()
        .filter(|(index, _)| !outcome.failed.contains(index))
        .map(|(_, id)| id.value.clone())
        .collect())
}
