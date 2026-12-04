use std::time::Duration;

use anyhow::Result;
use gpui::{
    App, ClickEvent, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable, Render, Task,
    WeakEntity,
};
use project::project_settings::ProjectSettings;
use remote::RemoteConnectionOptions;
use settings::Settings;
use ui::{ElevationIndex, Modal, ModalFooter, ModalHeader, Section, prelude::*};
use util::ResultExt as _;
use workspace::{ModalView, MultiWorkspace, Workspace};

use crate::remote_connections::{ReconnectCancelled, reconnect_remote_project_quietly};

/// Waits before each automatic reconnect attempt; the last one repeats until the host is back.
const AUTO_RECONNECT_DELAYS: [Duration; 5] = [
    Duration::ZERO,
    Duration::from_secs(5),
    Duration::from_secs(15),
    Duration::from_secs(30),
    Duration::from_secs(60),
];

#[derive(Clone)]
enum Host {
    CollabGuestProject,
    RemoteServerProject(RemoteConnectionOptions, bool),
}

pub struct DisconnectedOverlay {
    workspace: WeakEntity<Workspace>,
    host: Host,
    focus_handle: FocusHandle,
    finished: bool,
    /// The number of the next automatic reconnect attempt, `None` once the user stopped them.
    auto_reconnect_attempt: Option<usize>,
    reconnect_at: Option<std::time::Instant>,
    _auto_reconnect: Option<Task<()>>,
}

impl EventEmitter<DismissEvent> for DisconnectedOverlay {}
impl Focusable for DisconnectedOverlay {
    fn focus_handle(&self, _cx: &gpui::App) -> gpui::FocusHandle {
        self.focus_handle.clone()
    }
}
impl ModalView for DisconnectedOverlay {
    fn on_before_dismiss(
        &mut self,
        _window: &mut Window,
        _: &mut Context<Self>,
    ) -> workspace::DismissDecision {
        workspace::DismissDecision::Dismiss(self.finished)
    }
    fn fade_out_background(&self) -> bool {
        true
    }
}

impl DisconnectedOverlay {
    /// Lets another modal take this one's place, for a reconnect that did not start from
    /// its button.
    pub(crate) fn allow_dismissal(&mut self) {
        self.finished = true;
    }

    pub fn register(
        workspace: &mut Workspace,
        window: Option<&mut Window>,
        cx: &mut Context<Workspace>,
    ) {
        let Some(window) = window else {
            return;
        };
        cx.subscribe_in(
            workspace.project(),
            window,
            |workspace, project, event, window, cx| {
                if !matches!(
                    event,
                    project::Event::DisconnectedFromHost
                        | project::Event::DisconnectedFromRemote { .. }
                ) {
                    return;
                }
                let handle = cx.entity().downgrade();

                let remote_connection_options =
                    project.read(cx).remote_connection_options(cx).cloned();
                let host = if let Some(remote_connection_options) = remote_connection_options {
                    Host::RemoteServerProject(
                        remote_connection_options,
                        matches!(
                            event,
                            project::Event::DisconnectedFromRemote {
                                server_not_running: true
                            }
                        ),
                    )
                } else {
                    Host::CollabGuestProject
                };

                Self::show(workspace, handle, host, Some(0), window, cx);
            },
        )
        .detach();
    }

    fn show(
        workspace: &mut Workspace,
        handle: WeakEntity<Workspace>,
        host: Host,
        auto_reconnect_attempt: Option<usize>,
        window: &mut Window,
        cx: &mut Context<Workspace>,
    ) {
        workspace.toggle_modal(window, cx, |window, cx| {
            let mut overlay = DisconnectedOverlay {
                finished: false,
                workspace: handle,
                host,
                focus_handle: cx.focus_handle(),
                auto_reconnect_attempt: None,
                reconnect_at: None,
                _auto_reconnect: None,
            };
            if let Some(attempt) = auto_reconnect_attempt {
                overlay.schedule_auto_reconnect(attempt, window, cx);
            }
            overlay
        });
    }

    /// Dropping the overlay drops the countdown, so closing it stops the automatic attempts.
    fn schedule_auto_reconnect(
        &mut self,
        attempt: usize,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !matches!(self.host, Host::RemoteServerProject(..)) {
            return;
        }
        let delay = AUTO_RECONNECT_DELAYS
            .get(attempt)
            .or(AUTO_RECONNECT_DELAYS.last())
            .copied()
            .unwrap_or_default();
        self.auto_reconnect_attempt = Some(attempt);
        self.reconnect_at = Some(std::time::Instant::now() + delay);
        self._auto_reconnect = Some(cx.spawn_in(window, async move |this, cx| {
            let mut remaining = delay;
            while !remaining.is_zero() {
                let tick = remaining.min(Duration::from_secs(1));
                cx.background_executor().timer(tick).await;
                remaining -= tick;
                if this.update(cx, |_, cx| cx.notify()).is_err() {
                    return;
                }
            }
            this.update_in(cx, |this, window, cx| this.start_reconnect(window, cx))
                .log_err();
        }));
    }

    fn handle_reconnect(&mut self, _: &ClickEvent, window: &mut Window, cx: &mut Context<Self>) {
        self.start_reconnect(window, cx);
    }

    fn start_reconnect(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(workspace) = self.workspace.upgrade() else {
            return;
        };
        let next_attempt = self.auto_reconnect_attempt.map_or(1, |attempt| attempt + 1);
        self.finished = true;
        self._auto_reconnect = None;
        cx.emit(DismissEvent);
        let host = Some(self.host.clone());
        if let Some(task) = reconnect_with_host(&workspace, host, next_attempt, window, cx) {
            task.detach();
        }
    }

    /// When the next automatic reconnect starts, `None` once the user stopped them.
    pub fn time_until_reconnect(&self) -> Option<Duration> {
        self.reconnect_at
            .map(|reconnect_at| reconnect_at.saturating_duration_since(std::time::Instant::now()))
    }
    fn cancel(&mut self, _: &menu::Cancel, _: &mut Window, cx: &mut Context<Self>) {
        self.finished = true;
        cx.emit(DismissEvent)
    }
}

impl Render for DisconnectedOverlay {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let can_reconnect = matches!(self.host, Host::RemoteServerProject(..));

        let message = match &self.host {
            Host::CollabGuestProject => {
                "Your connection to the remote project has been lost.".to_string()
            }
            Host::RemoteServerProject(options, server_not_running) => {
                let autosave = if ProjectSettings::get_global(cx)
                    .session
                    .restore_unsaved_buffers
                {
                    "\nUnsaved changes are stored locally."
                } else {
                    ""
                };
                let reason = if *server_not_running {
                    "process exiting unexpectedly"
                } else {
                    "not responding"
                };
                let reconnecting = match self.reconnect_at {
                    Some(reconnect_at) => {
                        let seconds = reconnect_at
                            .saturating_duration_since(std::time::Instant::now())
                            .as_secs();
                        if seconds == 0 {
                            "\nReconnecting…".to_string()
                        } else {
                            format!("\nReconnecting in {seconds} s…")
                        }
                    }
                    None => String::new(),
                };
                format!(
                    "Your connection to {} has been lost due to the server {reason}.{autosave}{reconnecting}",
                    options.display_name(),
                )
            }
        };

        div()
            .track_focus(&self.focus_handle(cx))
            .elevation_3(cx)
            .on_action(cx.listener(Self::cancel))
            .occlude()
            .w(rems(24.))
            .max_h(rems(40.))
            .child(
                Modal::new("disconnected", None)
                    .header(
                        ModalHeader::new()
                            .show_dismiss_button(true)
                            .child(Headline::new("Disconnected").size(HeadlineSize::Small)),
                    )
                    .section(Section::new().child(Label::new(message)))
                    .footer(
                        ModalFooter::new().end_slot(
                            h_flex()
                                .gap_2()
                                .child(
                                    Button::new("close-window", "Close Window")
                                        .style(ButtonStyle::Filled)
                                        .layer(ElevationIndex::ModalSurface)
                                        .on_click(cx.listener(move |_, _, window, _| {
                                            window.remove_window();
                                        })),
                                )
                                .when(can_reconnect, |el| {
                                    el.child(
                                        Button::new("reconnect", "Reconnect")
                                            .style(ButtonStyle::Filled)
                                            .layer(ElevationIndex::ModalSurface)
                                            .start_icon(Icon::new(IconName::ArrowCircle))
                                            .on_click(cx.listener(Self::handle_reconnect)),
                                    )
                                }),
                        ),
                    ),
            )
    }
}

/// Reconnects a dead remote workspace without blocking prompts. The connection modal replaces
/// the Disconnected overlay while it runs; when the attempt fails the overlay comes back with
/// automatic attempt `next_attempt` scheduled, or without automatic attempts when the user
/// cancelled the connection. Returns `None` when the workspace is not a remote one.
pub fn reconnect_in_background(
    workspace: &Entity<Workspace>,
    next_attempt: usize,
    window: &mut Window,
    cx: &mut App,
) -> Option<Task<Result<()>>> {
    let host = workspace
        .read(cx)
        .active_modal::<DisconnectedOverlay>(cx)
        .map(|overlay| overlay.read(cx).host.clone());
    reconnect_with_host(workspace, host, next_attempt, window, cx)
}

fn reconnect_with_host(
    workspace: &Entity<Workspace>,
    host: Option<Host>,
    next_attempt: usize,
    window: &mut Window,
    cx: &mut App,
) -> Option<Task<Result<()>>> {
    let window_handle = window.window_handle().downcast::<MultiWorkspace>()?;
    let (host, connection_options, paths, app_state) = {
        let workspace = workspace.read(cx);
        let connection_options = workspace
            .project()
            .read(cx)
            .remote_connection_options(cx)
            .cloned()?;
        let host =
            host.unwrap_or_else(|| Host::RemoteServerProject(connection_options.clone(), true));
        let paths = workspace
            .root_paths(cx)
            .iter()
            .map(|path| path.to_path_buf())
            .collect();
        (
            host,
            connection_options,
            paths,
            workspace.app_state().clone(),
        )
    };
    let handle = workspace.downgrade();
    Some(workspace.update(cx, |_, cx| {
        cx.spawn_in(window, async move |workspace, cx| {
            let result = reconnect_remote_project_quietly(
                connection_options,
                paths,
                app_state,
                window_handle,
                cx,
            )
            .await;
            let Err(error) = result else {
                return Ok(());
            };
            let cancelled = error.downcast_ref::<ReconnectCancelled>().is_some();
            if !cancelled {
                log::warn!("reconnect attempt failed: {error:#}");
            }
            workspace
                .update_in(cx, |workspace, window, cx| {
                    if !workspace.project().read(cx).is_disconnected(cx)
                        || workspace.active_modal::<DisconnectedOverlay>(cx).is_some()
                    {
                        return;
                    }
                    let attempt = (!cancelled).then_some(next_attempt);
                    DisconnectedOverlay::show(workspace, handle, host, attempt, window, cx);
                })
                .log_err();
            Err(error)
        })
    }))
}
