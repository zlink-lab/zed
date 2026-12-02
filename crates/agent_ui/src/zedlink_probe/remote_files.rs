//! Reading files of SSH projects. The file is downloaded through the remote server into a local
//! temporary file once, and `project.file` is answered from that copy.

use std::{sync::Arc, time::SystemTime};

use ::fs::MTime;
use futures::{FutureExt as _, future::Shared};
use gpui::AsyncApp;
use project::{Project, ProjectEntryId, WorktreeId};
use tempfile::TempPath;

use super::*;

/// The socket thread gives up after 5 s, so a slower download answers `pending` and the client
/// asks again while it goes on.
const REPLY_DEADLINE: Duration = Duration::from_millis(3500);
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(120);
const WRITE_POLL: Duration = Duration::from_millis(50);
const MAX_CACHED_FILES: usize = 8;

type Download = Shared<Task<std::result::Result<Arc<TempPath>, &'static str>>>;

/// A changed file gets a new key, so a stale copy is never served.
#[derive(Clone, PartialEq, Eq)]
struct RemoteFileKey {
    project: gpui::EntityId,
    worktree_id: WorktreeId,
    path: String,
    size: u64,
    modified: Option<SystemTime>,
}

#[derive(Default)]
pub(super) struct RemoteFileState {
    downloads: RefCell<VecDeque<(RemoteFileKey, Download)>>,
}

pub(super) fn remote_project_file(
    file: FileRequest,
    project: Entity<Project>,
    worktree: &Entity<worktree::Worktree>,
    state: &ProbeState,
    cx: &mut App,
) -> ProbeResponse {
    let uploaded = uploaded_file_path(&file.path);
    // An upload sits in a git-excluded folder, which counts as ignored.
    let ignored_folder_file = uploaded || ignored_readable_extension(&file.path);
    let worktree = worktree.read(cx);
    let Some((entry_path, size, modified)) = RelPath::from_unix_str(&file.path)
        .ok()
        .and_then(|path| worktree.entry_for_path(path))
        .filter(|entry| {
            !entry.is_dir()
                && if uploaded {
                    !entry.is_external && !entry.is_fifo && entry.canonical_path.is_none()
                } else {
                    visible_worktree_entry(entry) || ignored_entry_readable(entry, &file.path)
                }
        })
        .map(|entry| {
            (
                entry.path.clone(),
                entry.size,
                entry.mtime.map(MTime::timestamp_for_user),
            )
        })
    else {
        // Ignored folders are scanned on demand: load the next level, the client asks again.
        if ignored_folder_file
            && let Some((worktree_id, entry_id)) = unloaded_ancestor(worktree, &file.path)
            && let Some(expand) = project.update(cx, |project, cx| {
                project.expand_entry(worktree_id, entry_id, cx)
            })
        {
            expand.detach_and_log_err(cx);
            return ProbeResponse::Ready(pending_reply(&file));
        }
        return ProbeResponse::Ready(error(&file.request_id, "FILE_UNAVAILABLE"));
    };
    if size > MAX_BINARY_FILE_BYTES {
        return ProbeResponse::Ready(error(&file.request_id, "FILE_TOO_LARGE"));
    }
    let worktree_id = worktree.id();
    let key = RemoteFileKey {
        project: project.entity_id(),
        worktree_id,
        path: file.path.clone(),
        size,
        modified,
    };

    let mut downloads = state.remote_files.downloads.borrow_mut();
    downloads.retain(|(_, download)| !matches!(download.peek(), Some(Err(_))));
    let download = match downloads.iter().find(|(cached, _)| *cached == key) {
        Some((_, download)) => download.clone(),
        None => {
            let download = cx
                .spawn(async move |cx| {
                    let timeout = cx.background_executor().timer(DOWNLOAD_TIMEOUT);
                    let download =
                        download_to_temp_file(project, worktree_id, entry_path, size, cx);
                    futures::select_biased! {
                        result = download.fuse() => result,
                        _ = timeout.fuse() => Err("FILE_UNAVAILABLE"),
                    }
                })
                .shared();
            downloads.push_back((key, download.clone()));
            while downloads.len() > MAX_CACHED_FILES {
                downloads.pop_front();
            }
            download
        }
    };
    drop(downloads);

    if let Some(result) = download.peek() {
        return ProbeResponse::Ready(downloaded_reply(&file, result));
    }
    let timer = cx.background_executor().timer(REPLY_DEADLINE);
    ProbeResponse::Pending(cx.spawn(async move |_| {
        let mut download = download.fuse();
        futures::select_biased! {
            result = download => downloaded_reply(&file, &result),
            _ = timer.fuse() => pending_reply(&file),
        }
    }))
}

fn pending_reply(file: &FileRequest) -> Value {
    success(
        &file.request_id,
        json!({"path": file.path, "outcome": "pending", "provisional": false}),
    )
}

/// The outermost folder above `path` whose contents the worktree has not scanned yet.
fn unloaded_ancestor(
    worktree: &worktree::Worktree,
    path: &str,
) -> Option<(WorktreeId, ProjectEntryId)> {
    path.match_indices('/').find_map(|(end, _)| {
        let folder = RelPath::from_unix_str(&path[..end]).ok()?;
        let entry = worktree.entry_for_path(folder)?;
        entry
            .kind
            .is_unloaded()
            .then_some((worktree.id(), entry.id))
    })
}

fn downloaded_reply(
    file: &FileRequest,
    result: &std::result::Result<Arc<TempPath>, &'static str>,
) -> Value {
    match result {
        Ok(local) => file_reply(file, local),
        Err(code) => error(&file.request_id, code),
    }
}

async fn download_to_temp_file(
    project: Entity<Project>,
    worktree_id: WorktreeId,
    path: Arc<RelPath>,
    size: u64,
    cx: &mut AsyncApp,
) -> std::result::Result<Arc<TempPath>, &'static str> {
    // Only the path is kept: the project writes the file itself once all chunks have arrived.
    let local = tempfile::Builder::new()
        .prefix("zlink-remote-")
        .tempfile()
        .map_err(|_| "FILE_UNAVAILABLE")?
        .into_temp_path();
    project
        .update(cx, |project, cx| {
            project.download_file(worktree_id, path, local.to_path_buf(), cx)
        })
        .await
        .map_err(|error| {
            log::warn!("ZedLink remote file download failed: {error:#}");
            "FILE_UNAVAILABLE"
        })?;
    // The remote server's reply can overtake the local write of the last chunk. A file that
    // changed since it was listed never reaches `size` and ends in the download timeout.
    while fs::metadata(&local).map_or(true, |metadata| metadata.len() < size) {
        cx.background_executor().timer(WRITE_POLL).await;
    }
    Ok(Arc::new(local))
}
