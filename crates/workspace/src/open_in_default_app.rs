//! Opening project files in the system's default application (see the
//! `open_in_default_app` setting). Files of remote projects are downloaded to
//! the local cache first and opened from there.

use std::{
    path::{Component, Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow};
use gpui::{App, Context, SharedString, Task};
use project::ProjectPath;
use settings::Settings as _;
use util::rel_path::RelPath;

use crate::{Toast, Workspace, WorkspaceSettings, notifications::NotificationId};

/// A double click in the project panel opens the same entry twice in a row;
/// the second request must not start the application again.
const REPEAT_WINDOW: Duration = Duration::from_millis(1500);

static LAST_REQUEST: Mutex<Option<(ProjectPath, Instant)>> = Mutex::new(None);

impl Workspace {
    /// Whether the `open_in_default_app` setting lists the extension of this file.
    pub fn opens_in_default_app(path: &RelPath, cx: &App) -> bool {
        let Some(extension) = path.extension() else {
            return false;
        };
        WorkspaceSettings::get_global(cx)
            .open_in_default_app
            .iter()
            .any(|listed| {
                listed
                    .trim_start_matches('.')
                    .eq_ignore_ascii_case(extension)
            })
    }

    /// Opens a project file in the system's default application. A file of a
    /// remote project is downloaded to the local cache first, always to the same
    /// place, so opening it again refreshes the copy.
    pub fn open_in_default_app(
        &mut self,
        project_path: ProjectPath,
        cx: &mut Context<Self>,
    ) -> Task<Result<()>> {
        if is_repeated_request(&project_path) {
            return Task::ready(Ok(()));
        }

        let project = self.project.read(cx);
        let Some(abs_path) = project.absolute_path(&project_path, cx) else {
            return Task::ready(Err(anyhow!(
                "{} is not in the project",
                project_path.path.as_unix_str()
            )));
        };
        if project.is_local() || project.is_via_wsl_with_host_interop(cx) {
            cx.open_with_system(&abs_path);
            return Task::ready(Ok(()));
        }
        if !project.is_via_remote_server() {
            return Task::ready(Err(anyhow!(
                "Files of shared projects cannot be opened in the default app"
            )));
        }
        if project
            .entry_for_path(&project_path, cx)
            .is_some_and(|entry| entry.is_dir())
        {
            return Task::ready(Err(anyhow!(
                "Only files of a remote project can be opened in the default app"
            )));
        }

        let host = project
            .remote_connection_options(cx)
            .map(|options| options.display_name())
            .unwrap_or_default();
        let destination = remote_copy_path(&host, &abs_path);
        let fs = project.fs().clone();
        let file_name = project_path.path.file_name().unwrap_or_default();
        let notification_id = NotificationId::Named(SharedString::from(format!(
            "open-in-default-app:{}",
            destination.display()
        )));
        self.show_toast(
            Toast::new(
                notification_id.clone(),
                format!("Downloading {file_name} from {host}…"),
            ),
            cx,
        );

        cx.spawn(async move |this, cx| {
            let downloaded: Result<()> = async {
                if let Some(parent) = destination.parent() {
                    fs.create_dir(parent).await?;
                }
                this.update(cx, |this, cx| {
                    this.project.update(cx, |project, cx| {
                        project.download_file(
                            project_path.worktree_id,
                            project_path.path.clone(),
                            destination.clone(),
                            cx,
                        )
                    })
                })?
                .await
            }
            .await;
            this.update(cx, |this, cx| {
                this.dismiss_notification(&notification_id, cx)
            })
            .ok();
            downloaded?;
            cx.update(|cx| cx.open_with_system(&destination));
            Ok(())
        })
    }
}

fn is_repeated_request(project_path: &ProjectPath) -> bool {
    let now = Instant::now();
    let mut last = LAST_REQUEST
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let repeated = last.as_ref().is_some_and(|(last_path, at)| {
        last_path == project_path && now.duration_since(*at) < REPEAT_WINDOW
    });
    if !repeated {
        *last = Some((project_path.clone(), now));
    }
    repeated
}

/// Where the local copy of a remote file lives: the cache directory, then the
/// host, then the file's absolute path on the host.
fn remote_copy_path(host: &str, remote_abs_path: &Path) -> PathBuf {
    let mut host: String = host
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '-' | '_' | '.' | '@') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if host.chars().all(|c| c == '.') {
        host = "remote".to_string();
    }
    let mut destination = dirs::cache_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("zed")
        .join("remote-files")
        .join(host);
    destination.extend(
        remote_abs_path
            .components()
            .filter_map(|component| match component {
                Component::Normal(part) => Some(part),
                _ => None,
            }),
    );
    destination
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_remote_copy_path_stays_in_cache() {
        let cache = dirs::cache_dir()
            .unwrap_or_else(std::env::temp_dir)
            .join("zed")
            .join("remote-files");
        assert_eq!(
            remote_copy_path("hotbot2", Path::new("/prj/web/shots/scroll.mp4")),
            cache.join("hotbot2/prj/web/shots/scroll.mp4")
        );
        assert_eq!(
            remote_copy_path("..", Path::new("/a/../../b.mp4")),
            cache.join("remote/a/b.mp4")
        );
        assert_eq!(
            remote_copy_path("[podman] box/1", Path::new("/x.pdf")),
            cache.join("_podman__box_1/x.pdf")
        );
    }
}
