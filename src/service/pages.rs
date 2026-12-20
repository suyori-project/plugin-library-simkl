use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::PageResponse;
use suyori_contracts::suyori::plugin::v1::RemoteLibraryEntry;
const MAX_ROWS: usize = 250;

/// Bind continuation offsets to the activity timestamp. A change between
/// requests must restart the pull, especially when the result implies deletions.
pub(super) fn page(
    entries: Vec<RemoteLibraryEntry>,
    watermark: &str,
    token: &str,
    size: u32,
) -> Result<(Vec<RemoteLibraryEntry>, PageResponse), ConnectError> {
    let invalid = || ConnectError::invalid_argument("invalid Simkl page token");
    let offset = if token.is_empty() {
        0
    } else {
        let (index, stamp) = token.split_once('/').ok_or_else(invalid)?;
        if stamp != watermark {
            return Err(ConnectError::aborted(
                "Simkl watchlist changed while paging",
            ));
        }
        index
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0 && *n < entries.len())
            .ok_or_else(invalid)?
    };
    let limit = if size == 0 {
        MAX_ROWS
    } else {
        (size as usize).min(MAX_ROWS)
    };
    let total = entries.len();
    let next = offset.saturating_add(limit);
    let next_page_token = if next < total {
        format!("{next}/{watermark}")
    } else {
        String::new()
    };
    Ok((
        entries.into_iter().skip(offset).take(limit).collect(),
        PageResponse {
            next_page_token,
            total_size: Some(total as u64),
            ..Default::default()
        },
    ))
}
