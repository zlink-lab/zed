//! Reading files of SSH projects. The file is downloaded through the remote server into a local
//! temporary file once, and `project.file` is answered from that copy.

use std::{rc::Rc, sync::Arc, time::SystemTime};

use ::fs::MTime;
use futures::{FutureExt as _, future::Shared};
use gpui::AsyncApp;
use project::{Project, ResolvedPath};
use tempfile::TempPath;

use super::*;

/// The socket thread gives up after 5 s, so a slower download answers `pending` and the client
/// asks again while it goes on.
const REPLY_DEADLINE: Duration = Duration::from_millis(3500);
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(120);
const ENTRY_POLL: Duration = Duration::from_millis(50);
const MAX_CACHED_FILES: usize = 8;

type Download = Shared<Task<std::result::Result<Arc<TempPath>, &'static str>>>;

#[derive(Clone, PartialEq, Eq)]
struct RemoteFileKey {
    project: gpui::EntityId,
    path: String,
    /// Size and modification time of a file the project lists: a changed file gets a new key.
    /// Unknown for any other file until it is downloaded.
    version: Option<(u64, Option<SystemTime>)>,
}

struct CachedDownload {
    key: RemoteFileKey,
    download: Download,
    /// Set once a client got the first bytes or the failure of this download.
    delivered: Rc<Cell<bool>>,
}

#[derive(Default)]
pub(super) struct RemoteFileState {
    downloads: RefCell<VecDeque<CachedDownload>>,
}

/// Whether a request is answered from an earlier download instead of a new one. `outcome` is
/// `None` while it runs. A file without a known version is fetched anew each time it is opened,
/// but its later chunks come from the copy the first one came from.
fn reusable(outcome: Option<bool>, delivered: bool, versioned: bool, first_chunk: bool) -> bool {
    match outcome {
        None => true,
        Some(false) => !delivered,
        Some(true) => versioned || !delivered || !first_chunk,
    }
}

pub(super) fn remote_project_file(
    file: FileRequest,
    project: Entity<Project>,
    worktree: &Entity<worktree::Worktree>,
    state: &ProbeState,
    cx: &mut App,
) -> ProbeResponse {
    let listed = RelPath::from_unix_str(&file.path)
        .ok()
        .and_then(|path| worktree.read(cx).entry_for_path(path))
        .filter(|entry| {
            !entry.is_dir()
                && !entry.is_fifo
                && !entry.is_external
                && entry.canonical_path.is_none()
        })
        .map(|entry| {
            (
                entry.path.clone(),
                entry.size,
                entry.mtime.map(MTime::timestamp_for_user),
            )
        });
    if let Some((_, size, _)) = &listed
        && *size > MAX_BINARY_FILE_BYTES
    {
        return ProbeResponse::Ready(error(&file.request_id, "FILE_TOO_LARGE"));
    }
    let key = RemoteFileKey {
        project: project.entity_id(),
        path: file.path.clone(),
        version: listed
            .as_ref()
            .map(|(_, size, modified)| (*size, *modified)),
    };
    let first_chunk = file.offset.unwrap_or(0) == 0;

    let mut downloads = state.remote_files.downloads.borrow_mut();
    downloads.retain(|cached| {
        cached.key != key
            || reusable(
                cached.download.peek().map(|result| result.is_ok()),
                cached.delivered.get(),
                key.version.is_some(),
                first_chunk,
            )
    });
    let (download, delivered) = match downloads.iter().find(|cached| cached.key == key) {
        Some(cached) => (cached.download.clone(), cached.delivered.clone()),
        None => {
            let abs_path = if Path::new(&file.path).is_absolute() || file.path.starts_with("~/") {
                file.path.clone()
            } else {
                let root = worktree.read(cx).abs_path();
                format!("{}/{}", root.to_string_lossy(), file.path)
            };
            let worktree = worktree.clone();
            let download = cx
                .spawn(async move |cx| {
                    let timeout = cx.background_executor().timer(DOWNLOAD_TIMEOUT);
                    let download = async {
                        let (worktree, path) = match listed {
                            Some((path, ..)) => (worktree, path),
                            None => (
                                single_file_worktree(&project, &abs_path, cx).await?,
                                RelPath::empty_arc(),
                            ),
                        };
                        download_to_temp_file(&project, &worktree, path, cx).await
                    };
                    futures::select_biased! {
                        result = download.boxed_local().fuse() => result,
                        _ = timeout.fuse() => Err("FILE_UNAVAILABLE"),
                    }
                })
                .shared();
            let delivered = Rc::new(Cell::new(false));
            downloads.push_back(CachedDownload {
                key,
                download: download.clone(),
                delivered: delivered.clone(),
            });
            while downloads.len() > MAX_CACHED_FILES {
                downloads.pop_front();
            }
            (download, delivered)
        }
    };
    drop(downloads);

    if let Some(result) = download.peek() {
        delivered.set(true);
        return ProbeResponse::Ready(downloaded_reply(&file, result));
    }
    let timer = cx.background_executor().timer(REPLY_DEADLINE);
    ProbeResponse::Pending(cx.spawn(async move |_| {
        let mut download = download.fuse();
        futures::select_biased! {
            result = download => {
                delivered.set(true);
                downloaded_reply(&file, &result)
            }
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

fn downloaded_reply(
    file: &FileRequest,
    result: &std::result::Result<Arc<TempPath>, &'static str>,
) -> Value {
    match result {
        Ok(local) => file_reply(file, local),
        Err(code) => error(&file.request_id, code),
    }
}

/// An invisible worktree of just the file at `abs_path`, the way Zed itself opens files that
/// are not part of a project. The remote server drops it together with the returned handle.
async fn single_file_worktree(
    project: &Entity<Project>,
    abs_path: &str,
    cx: &mut AsyncApp,
) -> std::result::Result<Entity<worktree::Worktree>, &'static str> {
    // A worktree of a folder would scan all of it, so folders are refused first.
    let resolved = project
        .update(cx, |project, cx| project.resolve_abs_path(abs_path, cx))
        .await;
    let Some(ResolvedPath::AbsPath {
        path,
        is_dir: false,
    }) = resolved
    else {
        return Err("FILE_UNAVAILABLE");
    };
    let worktree = project
        .update(cx, |project, cx| project.create_worktree(path, false, cx))
        .await
        .map_err(|error| {
            log::warn!("ZedLink could not open a remote file: {error:#}");
            "FILE_UNAVAILABLE"
        })?;
    loop {
        let entry = worktree.read_with(cx, |worktree, _| {
            worktree
                .root_entry()
                .map(|entry| (entry.is_dir() || entry.is_fifo, entry.size))
        });
        match entry {
            Some((true, _)) => return Err("FILE_UNAVAILABLE"),
            Some((_, size)) if size > MAX_BINARY_FILE_BYTES => return Err("FILE_TOO_LARGE"),
            Some(_) => return Ok(worktree),
            None => cx.background_executor().timer(ENTRY_POLL).await,
        }
    }
}

async fn download_to_temp_file(
    project: &Entity<Project>,
    worktree: &Entity<worktree::Worktree>,
    path: Arc<RelPath>,
    cx: &mut AsyncApp,
) -> std::result::Result<Arc<TempPath>, &'static str> {
    // Only the path is kept: the project writes the file itself once all chunks have arrived.
    let local = tempfile::Builder::new()
        .prefix("zlink-remote-")
        .tempfile()
        .map_err(|_| "FILE_UNAVAILABLE")?
        .into_temp_path();
    let worktree_id = worktree.read_with(cx, |worktree, _| worktree.id());
    project
        .update(cx, |project, cx| {
            project.download_file(worktree_id, path, local.to_path_buf(), cx)
        })
        .await
        .map_err(|error| {
            log::warn!("ZedLink remote file download failed: {error:#}");
            "FILE_UNAVAILABLE"
        })?;
    Ok(Arc::new(local))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlisted_files_are_fetched_once_per_opening() {
        // Polling while it downloads, then the first answer, then the following chunks.
        assert!(reusable(None, false, false, true));
        assert!(reusable(Some(true), false, false, true));
        assert!(reusable(Some(true), true, false, false));
        // Opened again: the file may have changed.
        assert!(!reusable(Some(true), true, false, true));
        assert!(reusable(Some(true), true, true, true));
    }

    #[test]
    fn a_failure_is_reported_once_and_then_retried() {
        assert!(reusable(Some(false), false, true, true));
        assert!(!reusable(Some(false), true, true, true));
    }
}
