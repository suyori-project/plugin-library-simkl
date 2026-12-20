//! Match acknowledgements by provider, collection and value, never by numeric ID alone.

use super::{Outcomes, SimklDomain, SimklError, Task, Value};
use crate::simkl::simkl_status_to_watch_status;
use suyori_contracts::suyori::common::v1::WatchStatus;

fn malformed() -> SimklError {
    SimklError::Upstream("invalid Simkl mutation acknowledgement".into())
}

fn matches(task: &Task, collection: Option<&str>, item: &Value) -> bool {
    if collection.is_some_and(|c| task.key() != c) {
        return false;
    }
    let Some((key, wanted)) = task.body["ids"]
        .as_object()
        .and_then(|ids| ids.iter().next())
    else {
        return false;
    };
    let actual = &item["ids"][key];
    let scalar = |v: &Value| match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    };
    scalar(actual).is_some_and(|v| Some(v) == scalar(wanted))
}

fn record_status(outcome: &mut Outcomes, task: &Task, raw: &str) -> Result<(), SimklError> {
    let status = simkl_status_to_watch_status(Some(raw));
    if status == WatchStatus::WATCH_STATUS_UNSPECIFIED {
        return Err(malformed());
    }
    outcome.status.insert(task.index, status);
    Ok(())
}

pub(super) fn apply(
    tasks: &[Task],
    result: &Value,
    deleting: bool,
    outcome: &mut Outcomes,
) -> Result<(), SimklError> {
    let changes = &result[if deleting { "deleted" } else { "added" }];
    let failures = result["not_found"].as_object().ok_or_else(malformed)?;
    if !changes.is_object() || result.get("error").is_some() {
        return Err(malformed());
    }
    for (group, items) in failures {
        let group = match group.as_str() {
            "shows" | "anime" | "episodes" => "shows",
            "movies" => "movies",
            _ if items.as_array().is_some_and(Vec::is_empty) => continue,
            _ => return Err(malformed()),
        };
        for item in items.as_array().ok_or_else(malformed)? {
            let mut found = false;
            for task in tasks.iter().filter(|t| matches(t, Some(group), item)) {
                found = true;
                outcome.failed.insert(task.index);
            }
            if !found {
                return Err(malformed());
            }
        }
    }
    for collection in ["shows", "movies"] {
        if let Some(items) = changes[collection].as_array() {
            for item in items {
                if let Some(dest) = item["to"].as_str() {
                    for task in tasks.iter().filter(|t| matches(t, Some(collection), item)) {
                        record_status(outcome, task, dest)?;
                    }
                }
            }
        }
    }
    for status in changes["statuses"].as_array().into_iter().flatten() {
        let resolved = &status["response"];
        let request = &status["request"];
        let collection = match request["type"].as_str() {
            Some("movie") => Some("movies"),
            Some("show" | "anime" | "tv") => Some("shows"),
            _ => None,
        };
        for task in tasks.iter().filter(|t| matches(t, collection, request)) {
            let expected = match task.domain {
                SimklDomain::Movie => "movie",
                SimklDomain::Anime => "anime",
                SimklDomain::Show => "tv",
            };
            if resolved["simkl_type"]
                .as_str()
                .is_some_and(|t| t != expected)
            {
                outcome.failed.insert(task.index);
            } else if let Some(raw) = resolved["status"].as_str() {
                record_status(outcome, task, raw)?;
            }
        }
    }
    Ok(())
}
