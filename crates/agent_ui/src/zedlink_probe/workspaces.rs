use std::collections::BTreeMap;

use futures::StreamExt as _;
use gpui::{AnyWindowHandle, WindowHandle};
use remote::{RemoteConnectionOptions, SshConnectionOptions};
use workspace::{MultiWorkspace, OpenMode, PathList, ProjectGroupKey, RemovalIntent, Workspace};

use super::*;
use crate::thread_metadata_store::{ThreadMetadata, ThreadMetadataStore};

const MAX_THREADS_PER_PROJECT: usize = 50;
const MIN_THREADS_PER_PROJECT: usize = 5;
// Keeps `workspace.list` well below the gateway's response limit.
const THREAD_BUDGET: usize = 3000;
const MAX_DIRECTORY_ENTRIES: usize = 2000;
/// How long `workspace.close` waits after the removal before returning freed heap memory to
/// the system: the project, its worktrees and agent connections are released over the next
/// effect cycles and their background tasks.
const RELEASE_MEMORY_DELAY: Duration = Duration::from_secs(10);

#[derive(Default)]
pub(super) struct WorkspaceState {
    opening: RefCell<HashSet<String>>,
    open_errors: RefCell<HashMap<String, String>>,
    pub(super) pending_thread_exposures: RefCell<HashSet<String>>,
    pub(super) imports: super::imports::ImportState,
    added_hosts: RefCell<Vec<SshConnectionOptions>>,
    browse_projects: RefCell<HashMap<String, BrowseConnection>>,
    directories: RefCell<HashMap<(String, String), DirectoryRecord>>,
    /// Workspaces held by the windows, by entity: when the bridge first saw each one and when
    /// it was last displayed. Zed itself keeps only the order of activations, not their time.
    seen: RefCell<HashMap<EntityId, SeenWorkspace>>,
}

#[derive(Clone, Copy)]
struct SeenWorkspace {
    /// Unix seconds.
    first_seen: u64,
    /// Unix seconds; `None` until the workspace is displayed while the bridge looks.
    last_displayed: Option<u64>,
}

impl SeenWorkspace {
    fn last_activity(self) -> u64 {
        self.last_displayed.unwrap_or(0).max(self.first_seen)
    }
}

/// A workspace that a window holds for a `workspace.list` project.
struct LoadedWorkspace {
    workspace: Entity<Workspace>,
    /// The window shows this workspace right now.
    displayed: bool,
}

enum BrowseConnection {
    Connecting,
    Ready(Entity<project::Project>),
    Failed,
}

enum DirectoryRecord {
    Loading,
    Ready { path: String, entries: Vec<Value> },
    Failed,
}

struct HostRecord {
    id: String,
    options: Option<RemoteConnectionOptions>,
    projects: BTreeMap<Vec<PathBuf>, ProjectRecord>,
}

#[derive(Default)]
struct ProjectRecord {
    open: bool,
    /// A window still holds this project with its remote connection lost.
    disconnected: bool,
    /// Unix seconds of the next automatic reconnect of the Disconnected overlay.
    reconnect_at: Option<u64>,
    /// The connection modal of a reconnect is up over the dead project.
    reconnecting: bool,
    threads: Vec<ThreadMetadata>,
    /// Every workspace that holds this project, live or with its connection lost.
    loaded: Vec<LoadedWorkspace>,
}

pub(super) fn host_id(options: Option<&RemoteConnectionOptions>) -> String {
    match options {
        None => "local".to_string(),
        Some(RemoteConnectionOptions::Ssh(options)) => {
            format!("ssh:{}", options.connection_string())
        }
        Some(RemoteConnectionOptions::Wsl(options)) => format!("wsl:{}", options.distro_name),
        Some(RemoteConnectionOptions::Docker(options)) => format!("docker:{}", options.name),
        #[cfg(any(test, feature = "test-support"))]
        Some(RemoteConnectionOptions::Mock(options)) => format!("mock:{}", options.id),
    }
}

fn project_id(host_id: &str, paths: &[PathBuf]) -> String {
    let paths = paths
        .iter()
        .map(|path| path.to_string_lossy())
        .collect::<Vec<_>>()
        .join("\n");
    format!("{host_id}\n{paths}")
}

/// The `workspace.list` host and project ids and labels of the workspace a thread runs in.
pub(super) fn thread_workspace_value(project: &Entity<project::Project>, cx: &App) -> Value {
    let key = project.read(cx).project_group_key(cx);
    let host_id = host_id(key.host());
    let paths = key.path_list().paths();
    json!({
        "host_id": host_id,
        "host_label": host_label(key.host()),
        "project_id": (!paths.is_empty()).then(|| project_id(&host_id, paths)),
        "workspace_label": (!paths.is_empty()).then(|| workspace_label(paths)),
        "workspace_paths": paths.iter().map(|path| path.to_string_lossy()).collect::<Vec<_>>(),
    })
}

pub(super) fn host_label(options: Option<&RemoteConnectionOptions>) -> String {
    match options {
        None => "This computer".to_string(),
        Some(options) => options.display_name(),
    }
}

fn workspace_label(paths: &[PathBuf]) -> String {
    paths
        .iter()
        .map(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| path.to_string_lossy().into_owned())
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn is_saved_thread(session_id: &str, cx: &App) -> bool {
    ThreadMetadataStore::try_global(cx).is_some_and(|store| {
        store
            .read(cx)
            .entry_by_session(&acp::SessionId::new(session_id.to_string()))
            .is_some()
    })
}

/// Saved threads only record the agent id; external agents get their display
/// name from an agent server store of an open project.
pub(super) fn saved_thread_agent_name(agent_id: &project::AgentId, cx: &App) -> String {
    if agent_id.as_ref() == agent::ZED_AGENT_ID.as_ref() {
        return "Zed Agent".to_string();
    }
    open_workspaces(cx)
        .iter()
        .find_map(|workspace| {
            workspace
                .read(cx)
                .project()
                .read(cx)
                .agent_server_store()
                .read(cx)
                .agent_display_name(agent_id)
        })
        .map(|name| name.to_string())
        .unwrap_or_else(|| agent_id.to_string())
}

pub(super) fn multi_workspace_windows(cx: &App) -> Vec<WindowHandle<MultiWorkspace>> {
    cx.windows()
        .into_iter()
        .filter_map(|window: AnyWindowHandle| window.downcast::<MultiWorkspace>())
        .collect()
}

pub(super) fn open_workspaces(cx: &App) -> Vec<Entity<Workspace>> {
    multi_workspace_windows(cx)
        .into_iter()
        .filter_map(|window| window.read(cx).ok())
        .flat_map(|multi_workspace| multi_workspace.workspaces().cloned().collect::<Vec<_>>())
        .collect()
}

fn collect_hosts(state: &WorkspaceState, cx: &App) -> Vec<HostRecord> {
    let mut hosts: Vec<HostRecord> = vec![HostRecord {
        id: host_id(None),
        options: None,
        projects: BTreeMap::new(),
    }];
    fn host_entry<'a>(
        hosts: &'a mut Vec<HostRecord>,
        options: Option<&RemoteConnectionOptions>,
    ) -> &'a mut HostRecord {
        let id = host_id(options);
        let index = match hosts.iter().position(|host| host.id == id) {
            Some(index) => index,
            None => {
                hosts.push(HostRecord {
                    id,
                    options: options.cloned(),
                    projects: BTreeMap::new(),
                });
                hosts.len() - 1
            }
        };
        &mut hosts[index]
    }

    let saved_connections = cx
        .global::<SettingsStore>()
        .merged_settings()
        .remote
        .ssh_connections
        .clone()
        .unwrap_or_default();
    for connection in saved_connections {
        let projects = connection.projects.clone();
        let options = RemoteConnectionOptions::Ssh(SshConnectionOptions::from(connection));
        let host = host_entry(&mut hosts, Some(&options));
        for project in projects {
            let paths = PathList::new(&project.paths).paths().to_vec();
            if !paths.is_empty() {
                host.projects.entry(paths).or_default();
            }
        }
    }
    for options in state.added_hosts.borrow().iter() {
        host_entry(
            &mut hosts,
            Some(&RemoteConnectionOptions::Ssh(options.clone())),
        );
    }

    for window in multi_workspace_windows(cx) {
        let Ok(multi_workspace) = window.read(cx) else {
            continue;
        };
        for key in multi_workspace.project_group_keys() {
            let paths = key.path_list().paths().to_vec();
            if !paths.is_empty() {
                host_entry(&mut hosts, key.host())
                    .projects
                    .entry(paths)
                    .or_default();
            }
        }
        let displayed_workspace = multi_workspace.workspace().clone();
        for workspace in multi_workspace.workspaces() {
            let project = workspace.read(cx).project().read(cx);
            let key = project.project_group_key(cx);
            let paths = key.path_list().paths().to_vec();
            if !paths.is_empty() {
                // A dead SSH project is reported closed so the phone reopens it
                // (`workspace.open` reconnects it) before creating a thread there.
                let live = !project.is_disconnected(cx);
                let reconnect_at = if live {
                    None
                } else {
                    workspace
                        .read(cx)
                        .active_modal::<recent_projects::disconnected_overlay::DisconnectedOverlay>(
                            cx,
                        )
                        .and_then(|overlay| overlay.read(cx).time_until_reconnect())
                        .and_then(|delay| {
                            (std::time::SystemTime::now() + delay)
                                .duration_since(std::time::UNIX_EPOCH)
                                .ok()
                        })
                        .map(|time| time.as_secs())
                };
                let record = host_entry(&mut hosts, key.host())
                    .projects
                    .entry(paths)
                    .or_default();
                record.open |= live;
                record.disconnected |= !live;
                record.reconnect_at = record.reconnect_at.or(reconnect_at);
                record.reconnecting |= !live
                    && workspace
                        .read(cx)
                        .active_modal::<recent_projects::RemoteConnectionModal>(cx)
                        .is_some();
                record.loaded.push(LoadedWorkspace {
                    workspace: workspace.clone(),
                    displayed: *workspace == displayed_workspace,
                });
            }
        }
    }

    if let Some(store) = ThreadMetadataStore::try_global(cx) {
        for metadata in store.read(cx).entries() {
            if metadata.archived || metadata.session_id.is_none() {
                continue;
            }
            let paths = metadata.main_worktree_paths().paths().to_vec();
            if paths.is_empty() {
                continue;
            }
            host_entry(&mut hosts, metadata.remote_connection.as_ref())
                .projects
                .entry(paths)
                .or_default()
                .threads
                .push(metadata.clone());
        }
    }
    hosts
}

/// The host id and folders behind a `workspace.list` `project_id`.
pub(super) fn project_location(
    project_id: &str,
    state: &ProbeState,
    cx: &App,
) -> Option<(String, Vec<PathBuf>)> {
    collect_hosts(&state.workspaces, cx)
        .into_iter()
        .find_map(|host| {
            let paths = host
                .projects
                .keys()
                .find(|paths| self::project_id(&host.id, paths) == project_id)?
                .clone();
            Some((host.id, paths))
        })
}

/// Id and label of every host `workspace.list` reports.
pub(super) fn known_hosts(state: &ProbeState, cx: &App) -> Vec<(String, String)> {
    collect_hosts(&state.workspaces, cx)
        .into_iter()
        .map(|host| (host.id, host_label(host.options.as_ref())))
        .collect()
}

fn host_value(
    host: &HostRecord,
    state: &WorkspaceState,
    loaded: &HashSet<String>,
    thread_limit: usize,
    cx: &App,
) -> Value {
    let label = host_label(host.options.as_ref());
    let (kind, detail, connected) = match &host.options {
        None => ("local", None, true),
        Some(options) => {
            let kind = match options {
                RemoteConnectionOptions::Ssh(_) => "ssh",
                RemoteConnectionOptions::Wsl(_) => "wsl",
                _ => "container",
            };
            let detail = match options {
                RemoteConnectionOptions::Ssh(ssh) => Some(ssh.connection_string()),
                _ => None,
            };
            (kind, detail, remote::has_active_connection(options, cx))
        }
    };
    let mut projects = host
        .projects
        .iter()
        .map(|(paths, project)| {
            let id = project_id(&host.id, paths);
            let mut threads = project.threads.iter().collect::<Vec<_>>();
            threads.sort_by_key(|thread| std::cmp::Reverse(thread.updated_at));
            let updated_at = threads.first().map(|thread| thread.updated_at);
            let threads = threads
                .into_iter()
                .take(thread_limit)
                .filter_map(|thread| {
                    let session_id = thread.session_id.as_ref()?.to_string();
                    let is_native = thread.agent_id.as_ref() == agent::ZED_AGENT_ID.as_ref();
                    Some(json!({
                        "thread_id": session_id,
                        "title": thread.title().map(|title| title.to_string()),
                        "agent": thread.agent_id.to_string(),
                        "agent_id": thread.agent_id.to_string(),
                        "agent_name": saved_thread_agent_name(&thread.agent_id, cx),
                        "agent_kind": if is_native { "zed" } else { "external_acp" },
                        "updated_at": thread.updated_at.to_rfc3339(),
                        "loaded": loaded.contains(&session_id),
                    }))
                })
                .collect::<Vec<_>>();
            let name = workspace_label(paths);
            let is_loaded = !project.loaded.is_empty();
            let value = json!({
                "project_id": id,
                "host_id": host.id,
                "paths": paths.iter().map(|path| path.to_string_lossy()).collect::<Vec<_>>(),
                "name": name,
                "open": project.open,
                "disconnected": project.disconnected && !project.open,
                "reconnect_at": project.reconnect_at.filter(|_| !project.open),
                "opening": state.opening.borrow().contains(&id)
                    || (project.reconnecting && !project.open),
                "error": state.open_errors.borrow().get(&id),
                // A window holds the project (live or disconnected); `workspace.close` unloads it.
                "loaded": is_loaded,
                "displayed": project.loaded.iter().any(|loaded| loaded.displayed),
                "idle_seconds": is_loaded
                    .then(|| project_idle_seconds(project, state, unix_now()))
                    .flatten(),
                "busy": is_loaded.then(|| project_busy(project, &id, state, cx)).flatten(),
                "threads": threads,
            });
            (project.open, updated_at, value)
        })
        .collect::<Vec<_>>();
    projects.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| right.0.cmp(&left.0)));
    json!({
        "host_id": host.id,
        "kind": kind,
        "label": label,
        "detail": detail,
        "connected": connected,
        "projects": projects.into_iter().map(|(_, _, value)| value).collect::<Vec<_>>(),
    })
}

pub(super) enum ProjectLocation {
    Open(Entity<project::Project>),
    /// The canonical first folder of a local `workspace.list` project that no window has open.
    ClosedLocal(PathBuf),
}

pub(super) fn project_in_scope(
    project: &Entity<project::Project>,
    state: &ProbeState,
    cx: &App,
) -> bool {
    let Some(root) = state.thread_scope() else {
        return true;
    };
    project
        .read(cx)
        .visible_worktrees(cx)
        .any(|worktree| worktree.read(cx).abs_path().as_ref() == root)
}

/// Resolves a `workspace.list` `project_id`. Projects that are not open are only reachable
/// with workspace control, the setting that lists them in the first place.
pub(super) fn resolve_project_id(
    project_id: &str,
    state: &ProbeState,
    cx: &App,
) -> std::result::Result<ProjectLocation, &'static str> {
    if let Some(project) = open_workspaces(cx)
        .into_iter()
        .map(|workspace| workspace.read(cx).project().clone())
        .find(|project| {
            thread_workspace_value(project, cx)["project_id"].as_str() == Some(project_id)
        })
    {
        return if project_in_scope(&project, state, cx) {
            Ok(ProjectLocation::Open(project))
        } else {
            Err("INVALID_REQUEST")
        };
    }
    if !state.permissions.get().workspace_control {
        return Err("INVALID_REQUEST");
    }
    let hosts = collect_hosts(&state.workspaces, cx);
    let (host, paths) = hosts
        .iter()
        .find_map(|host| {
            host.projects
                .keys()
                .find(|paths| self::project_id(&host.id, paths) == project_id)
                .map(|paths| (host, paths))
        })
        .ok_or("INVALID_REQUEST")?;
    if host.options.is_some() {
        return Err("PROJECT_NOT_OPEN");
    }
    let first = paths.first().ok_or("INVALID_REQUEST")?;
    let root = fs::canonicalize(first).map_err(|_| "WORKSPACE_UNAVAILABLE")?;
    if !root.is_dir() {
        return Err("WORKSPACE_UNAVAILABLE");
    }
    Ok(ProjectLocation::ClosedLocal(root))
}

/// Canonical folders of the local projects whose files a phone may read by absolute path from
/// another project's thread: the ones a window has open when the settings expose every
/// project, those no window holds only with workspace control, the setting that lists them.
pub(super) fn other_local_roots(state: &ProbeState, cx: &App) -> Vec<PathBuf> {
    let permissions = state.permissions.get();
    if !permissions.all_projects && !permissions.workspace_control {
        return Vec::new();
    }
    collect_hosts(&state.workspaces, cx)
        .into_iter()
        .filter(|host| host.options.is_none())
        .flat_map(|host| host.projects)
        .filter(|(_, project)| project.open || permissions.workspace_control)
        .flat_map(|(paths, _)| paths)
        .filter_map(|path| fs::canonicalize(path).ok())
        .collect()
}

pub(super) fn probe_state(cx: &App) -> Option<Rc<ProbeState>> {
    cx.try_global::<ProbeGlobal>()
        .map(|global| global.0.clone())
}

pub(super) fn workspace_list(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    let loaded = loaded_thread_views(None, cx)
        .into_iter()
        .map(|(thread, _)| thread.read(cx).session_id().to_string())
        .collect::<HashSet<_>>();
    let hosts = collect_hosts(&state.workspaces, cx);
    let project_count = hosts.iter().map(|host| host.projects.len()).sum::<usize>();
    let thread_limit = (THREAD_BUDGET / project_count.max(1))
        .clamp(MIN_THREADS_PER_PROJECT, MAX_THREADS_PER_PROJECT);
    let hosts = hosts
        .iter()
        .map(|host| host_value(host, &state.workspaces, &loaded, thread_limit, cx))
        .collect::<Vec<_>>();
    success(&request.request_id, json!({ "hosts": hosts }))
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// Notes which workspace each window displays now. Runs before every bridge request; the
/// gateway polls every second or two, so "last displayed" is that fresh.
pub(super) fn note_workspaces(state: &WorkspaceState, cx: &App) {
    let now = unix_now();
    let mut seen = state.seen.borrow_mut();
    let mut present = HashSet::new();
    for window in multi_workspace_windows(cx) {
        let Ok(multi_workspace) = window.read(cx) else {
            continue;
        };
        let displayed = multi_workspace.workspace().entity_id();
        for workspace in multi_workspace.workspaces() {
            let id = workspace.entity_id();
            present.insert(id);
            let record = seen.entry(id).or_insert(SeenWorkspace {
                first_seen: now,
                last_displayed: None,
            });
            if id == displayed {
                record.last_displayed = Some(now);
            }
        }
    }
    seen.retain(|id, _| present.contains(id));
}

/// Seconds since anything happened in a loaded project: one of its workspaces was opened or
/// displayed, or one of its threads was updated. `None` before the bridge has seen it.
fn project_idle_seconds(project: &ProjectRecord, state: &WorkspaceState, now: u64) -> Option<u64> {
    let seen = state.seen.borrow();
    let workspace_activity = project
        .loaded
        .iter()
        .map(|loaded| {
            seen.get(&loaded.workspace.entity_id())
                .map(|seen| seen.last_activity())
        })
        .collect::<Option<Vec<_>>>()?
        .into_iter()
        .max()?;
    let thread_activity = project
        .threads
        .iter()
        .map(|thread| u64::try_from(thread.updated_at.timestamp()).unwrap_or(0))
        .max()
        .unwrap_or(0);
    Some(now.saturating_sub(workspace_activity.max(thread_activity)))
}

/// Why a loaded project must stay loaded right now. `None` means unloading it stops nothing
/// that runs and asks the user nothing.
fn project_busy(
    project: &ProjectRecord,
    project_id: &str,
    state: &WorkspaceState,
    cx: &App,
) -> Option<&'static str> {
    if project.loaded.iter().any(|loaded| loaded.displayed) {
        return Some("displayed");
    }
    if state.opening.borrow().contains(project_id) || project.reconnecting {
        return Some("opening");
    }
    project
        .loaded
        .iter()
        .find_map(|loaded| workspace_busy(&loaded.workspace, cx))
}

fn workspace_busy(workspace: &Entity<Workspace>, cx: &App) -> Option<&'static str> {
    let workspace = workspace.read(cx);
    if let Some(panel) = workspace.panel::<AgentPanel>(cx) {
        for conversation in panel.read(cx).conversation_views() {
            let Some(connected) = conversation.read(cx).as_connected() else {
                continue;
            };
            // The root thread and its subagents.
            for view in connected.threads.values() {
                let view = view.read(cx);
                let thread = view.thread.read(cx);
                if thread.status() != ThreadStatus::Idle {
                    return Some("thread_running");
                }
                if view.has_queued_messages() {
                    return Some("thread_queued");
                }
                if thread_waits_for_user(thread) {
                    return Some("waiting_approval");
                }
            }
        }
    }
    let is_remote = workspace.project().read(cx).is_via_remote_server();
    for terminal in workspace_terminal_views(workspace, cx) {
        if terminal_busy(&terminal, is_remote, cx) {
            return Some("terminal_running");
        }
    }
    if workspace
        .items(cx)
        .any(|item| item.downcast::<TerminalView>().is_none() && item.is_dirty(cx))
    {
        return Some("unsaved");
    }
    None
}

fn thread_waits_for_user(thread: &AcpThread) -> bool {
    thread.entries().iter().any(|entry| match entry {
        AgentThreadEntry::ToolCall(tool) => {
            matches!(tool.status(), ToolCallStatus::WaitingForConfirmation)
        }
        AgentThreadEntry::Elicitation(id) => {
            thread.elicitation(id).is_some_and(|(_, elicitation)| {
                matches!(
                    elicitation.status,
                    acp_thread::ElicitationStatus::Pending { .. }
                )
            })
        }
        _ => false,
    })
}

fn workspace_terminal_views(workspace: &Workspace, cx: &App) -> Vec<Entity<TerminalView>> {
    let mut panes = workspace.panes().to_vec();
    if let Some(panel) = workspace.panel::<TerminalPanel>(cx) {
        panes.extend(panel.read(cx).panes().into_iter().cloned());
    }
    panes
        .iter()
        .flat_map(|pane| {
            pane.read(cx)
                .items()
                .filter_map(|item| item.downcast::<TerminalView>())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// A running task, or a shell with something started in it. The processes of a remote
/// shell are not visible from here, so a remote shell always counts.
fn terminal_busy(view: &Entity<TerminalView>, is_remote: bool, cx: &App) -> bool {
    let terminal = view.read(cx).terminal().read(cx);
    if let Some(task) = terminal.task() {
        return task.status == TaskStatus::Running;
    }
    if is_remote {
        return true;
    }
    let Some(pid) = terminal.pid() else {
        return true;
    };
    let pid = pid.as_u32();
    fs::read_to_string(format!("/proc/{pid}/task/{pid}/children"))
        .map_or(true, |children| !children.trim().is_empty())
}

/// `workspace.close {project_id, min_idle_seconds?}`: unloads a project the way removing it
/// from a window with "keep project" does. Its row stays in the sidebar and in
/// `workspace.list` (`open: false`), `workspace.open` and `thread.open` load it again. The
/// project's worktrees, language servers, context servers and agent connections go away.
///
/// Refuses (`closed: false` with a `reason`) while the project is displayed, opening, has a
/// thread working or waiting for the user, a running terminal or unsaved files, and, with
/// `min_idle_seconds`, while it was used more recently than that.
pub(super) fn workspace_close(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    let Some(project_id) = request
        .params
        .get("project_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return error(&request.request_id, "INVALID_REQUEST");
    };
    let min_idle_seconds = request
        .params
        .get("min_idle_seconds")
        .and_then(Value::as_u64);
    let hosts = collect_hosts(&state.workspaces, cx);
    let Some((name, project)) = hosts.iter().find_map(|host| {
        host.projects
            .iter()
            .find(|(paths, _)| self::project_id(&host.id, paths) == project_id)
            .map(|(paths, project)| (workspace_label(paths), project))
    }) else {
        return error(&request.request_id, "INVALID_REQUEST");
    };
    let refuse = |reason: &str, idle_seconds: Option<u64>| {
        success(
            &request.request_id,
            json!({"closed": false, "reason": reason, "idle_seconds": idle_seconds}),
        )
    };
    if project.loaded.is_empty() {
        return refuse("not_loaded", None);
    }
    let idle_seconds = project_idle_seconds(project, &state.workspaces, unix_now());
    if let Some(reason) = project_busy(project, project_id, &state.workspaces, cx) {
        return refuse(reason, idle_seconds);
    }
    if let Some(min_idle_seconds) = min_idle_seconds
        && idle_seconds.is_none_or(|idle| idle < min_idle_seconds)
    {
        return refuse("recently_used", idle_seconds);
    }

    let doomed = project
        .loaded
        .iter()
        .map(|loaded| loaded.workspace.clone())
        .collect::<Vec<_>>();
    let mut removals = Vec::new();
    for window in multi_workspace_windows(cx) {
        let in_window = window
            .read(cx)
            .map(|multi_workspace| {
                multi_workspace
                    .workspaces()
                    .filter(|workspace| doomed.contains(workspace))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if in_window.is_empty() {
            continue;
        }
        if let Ok(task) = window.update(cx, |multi_workspace, window, cx| {
            multi_workspace.remove(in_window, RemovalIntent::KeepProject, window, cx)
        }) {
            removals.push(task);
        }
    }
    if removals.is_empty() {
        return error(&request.request_id, "WORKSPACE_UNAVAILABLE");
    }
    log::info!(
        "zedlink: unloading project {name} ({} workspace(s), idle {}s)",
        doomed.len(),
        idle_seconds.unwrap_or(0)
    );
    drop(doomed);
    cx.spawn(async move |cx| {
        let mut removed = false;
        for removal in removals {
            match removal.await {
                Ok(done) => removed |= done,
                Err(error) => log::warn!("zedlink: unloading project {name} failed: {error:#}"),
            }
        }
        if removed {
            cx.background_executor().timer(RELEASE_MEMORY_DELAY).await;
            cx.background_executor()
                .spawn(async { release_free_memory() })
                .await;
            log::info!("zedlink: unloaded project {name}");
        }
    })
    .detach();
    success(
        &request.request_id,
        json!({"closed": true, "idle_seconds": idle_seconds}),
    )
}

/// Hands free heap pages back to the system. Zed on Linux uses the glibc allocator, which
/// otherwise keeps (and lets swap) the memory of everything a closed project held.
fn release_free_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: `malloc_trim` only releases free memory of the allocator; it locks the arenas
    // itself and may run on any thread.
    unsafe {
        libc::malloc_trim(0);
    }
}

fn requested_paths(request: &ProbeRequest) -> Option<Vec<PathBuf>> {
    let paths = request
        .params
        .get("paths")?
        .as_array()?
        .iter()
        .map(|path| {
            path.as_str()
                .filter(|path| !path.is_empty())
                .map(PathBuf::from)
        })
        .collect::<Option<Vec<_>>>()?;
    (!paths.is_empty() && paths.len() <= 16 && paths.iter().all(|path| path.is_absolute()))
        .then_some(paths)
}

fn host_options(
    state: &WorkspaceState,
    host_id: &str,
    cx: &App,
) -> Option<Option<RemoteConnectionOptions>> {
    collect_hosts(state, cx)
        .into_iter()
        .find(|host| host.id == host_id)
        .map(|host| host.options)
}

pub(super) fn workspace_open(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    if !params_contain_only(
        &request.params,
        &["instance_id", "epoch", "host_id", "paths"],
    ) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let (Some(host_id), Some(paths)) = (
        request.params.get("host_id").and_then(Value::as_str),
        requested_paths(request),
    ) else {
        return error(&request.request_id, "INVALID_REQUEST");
    };
    let Some(options) = host_options(&state.workspaces, host_id, cx) else {
        return error(&request.request_id, "HOST_UNAVAILABLE");
    };
    let path_list = PathList::new(&paths);
    let id = project_id(host_id, path_list.paths());
    let matching = open_workspaces(cx)
        .into_iter()
        .filter(|workspace| {
            let key = workspace.read(cx).project().read(cx).project_group_key(cx);
            key.path_list() == &path_list && host_id_matches(key.host(), host_id)
        })
        .collect::<Vec<_>>();
    if matching
        .iter()
        .any(|workspace| !workspace.read(cx).project().read(cx).is_disconnected(cx))
    {
        return success(&request.request_id, json!({ "outcome": "open" }));
    }
    if let Some(dead) = matching.first() {
        if let Err(code) = reconnect_workspace(id, dead, None, cx) {
            return error(&request.request_id, code);
        }
        return success(&request.request_id, json!({ "outcome": "opening" }));
    }
    if !state.workspaces.opening.borrow().contains(&id) {
        if let Err(code) = open_workspace(id, path_list, options, None, cx) {
            return error(&request.request_id, code);
        }
    }
    success(&request.request_id, json!({ "outcome": "opening" }))
}

fn host_id_matches(options: Option<&RemoteConnectionOptions>, host_id: &str) -> bool {
    self::host_id(options) == host_id
}

/// Opens (or finds) a workspace the way Zed's sidebar does, including the SSH
/// connection modal on the desktop, then optionally loads a thread into it.
fn open_workspace(
    project_id: String,
    paths: PathList,
    host: Option<RemoteConnectionOptions>,
    thread: Option<ThreadMetadata>,
    cx: &mut App,
) -> Result<(), &'static str> {
    let Some(state) = probe_state(cx) else {
        return Err("INSTANCE_UNAVAILABLE");
    };
    let window = multi_workspace_windows(cx)
        .into_iter()
        .find(|window| {
            window.read(cx).is_ok_and(|multi_workspace| {
                multi_workspace
                    .project_group_keys()
                    .iter()
                    .any(|key| key.path_list() == &paths && key.host() == host.as_ref())
            })
        })
        .or_else(|| {
            cx.active_window()
                .and_then(|window| window.downcast::<MultiWorkspace>())
        })
        .or_else(|| multi_workspace_windows(cx).into_iter().next())
        .ok_or("WORKSPACE_UNAVAILABLE")?;

    state
        .workspaces
        .opening
        .borrow_mut()
        .insert(project_id.clone());
    state
        .workspaces
        .open_errors
        .borrow_mut()
        .remove(&project_id);
    let cleanup = (state.clone(), project_id.clone());
    let provisional_key = ProjectGroupKey::new(host.clone(), paths.clone());
    let result = window.update(cx, |multi_workspace, window, cx| {
        let modal_workspace = multi_workspace.workspace().clone();
        let open_task = multi_workspace.find_or_create_workspace(
            paths,
            host,
            Some(provisional_key),
            {
                let modal_workspace = modal_workspace.clone();
                move |options, window, cx| {
                    remote_connection::connect_with_modal(&modal_workspace, options, window, cx)
                }
            },
            None,
            OpenMode::Add,
            None,
            window,
            cx,
        );
        cx.spawn_in(window, async move |_, cx| {
            let result = open_task.await;
            remote_connection::dismiss_connection_modal(&modal_workspace, cx);
            state.workspaces.opening.borrow_mut().remove(&project_id);
            let workspace = match result {
                Ok(workspace) => workspace,
                Err(open_error) => {
                    state.workspaces.open_errors.borrow_mut().insert(
                        project_id,
                        format!("{open_error:#}").chars().take(512).collect(),
                    );
                    return Err(open_error);
                }
            };
            if let Some(thread) = thread {
                cx.update(|window, cx| load_thread_in_workspace(&workspace, thread, window, cx))?;
            }
            anyhow::Ok(())
        })
        .detach_and_log_err(cx);
    });
    if result.is_err() {
        let (state, project_id) = cleanup;
        state.workspaces.opening.borrow_mut().remove(&project_id);
        return Err("WORKSPACE_UNAVAILABLE");
    }
    Ok(())
}

fn is_live_workspace_for(
    workspace: &Entity<Workspace>,
    options: &RemoteConnectionOptions,
    paths: &PathList,
    cx: &App,
) -> bool {
    let workspace = workspace.read(cx);
    let project = workspace.project().read(cx);
    !project.is_disconnected(cx)
        && project.remote_connection_options(cx) == Some(options)
        && &PathList::new(&workspace.root_paths(cx)) == paths
}

/// An SSH project whose remote server has exited (it quits ten minutes after its last
/// client is gone, e.g. while the laptop sleeps) stays dead until it is reopened. This
/// reopens it the way the "Reconnect" button of Zed's disconnected overlay does, then
/// optionally loads a thread into the fresh workspace.
pub(super) fn reconnect_workspace(
    project_id: String,
    dead: &Entity<Workspace>,
    thread: Option<ThreadMetadata>,
    cx: &mut App,
) -> Result<(), &'static str> {
    let Some(state) = probe_state(cx) else {
        return Err("INSTANCE_UNAVAILABLE");
    };
    if state.workspaces.opening.borrow().contains(&project_id) {
        return Ok(());
    }
    // An automatic attempt of the Disconnected overlay is already connecting.
    if dead
        .read(cx)
        .active_modal::<recent_projects::RemoteConnectionModal>(cx)
        .is_some()
    {
        return Ok(());
    }
    let (options, paths) = {
        let workspace = dead.read(cx);
        let Some(options) = workspace
            .project()
            .read(cx)
            .remote_connection_options(cx)
            .cloned()
        else {
            return Err("WORKSPACE_UNAVAILABLE");
        };
        let paths = workspace
            .root_paths(cx)
            .iter()
            .map(|path| path.to_path_buf())
            .collect::<Vec<_>>();
        (options, paths)
    };
    let window = multi_workspace_windows(cx)
        .into_iter()
        .find(|window| {
            window.read(cx).is_ok_and(|multi_workspace| {
                multi_workspace
                    .workspaces()
                    .any(|candidate| candidate == dead)
            })
        })
        .ok_or("WORKSPACE_UNAVAILABLE")?;

    state
        .workspaces
        .opening
        .borrow_mut()
        .insert(project_id.clone());
    state
        .workspaces
        .open_errors
        .borrow_mut()
        .remove(&project_id);
    log::info!("zedlink: reconnecting a disconnected remote project");
    let dead = dead.clone();
    cx.spawn(async move |cx| {
        // Unlike `open_remote_project`, a failure does not leave a Retry/Cancel prompt on the
        // desktop; the Disconnected overlay returns and keeps retrying.
        let result = match window.update(cx, |_, window, cx| {
            recent_projects::disconnected_overlay::reconnect_in_background(&dead, 1, window, cx)
        }) {
            Ok(Some(task)) => task.await,
            Ok(None) => Err(anyhow::anyhow!("the project is not a remote one")),
            Err(error) => Err(error),
        };
        state.workspaces.opening.borrow_mut().remove(&project_id);
        let path_list = PathList::new(&paths);
        let reconnected = window.update(cx, |multi_workspace, window, cx| {
            let workspace = multi_workspace
                .workspaces()
                .find(|candidate| is_live_workspace_for(candidate, &options, &path_list, cx))
                .cloned();
            if let (Some(workspace), Some(thread)) = (workspace.as_ref(), thread) {
                load_thread_in_workspace(workspace, thread, window, cx);
            }
            workspace.is_some()
        });
        let failure = match (result, reconnected) {
            (Err(open_error), _) | (_, Err(open_error)) => Some(format!("{open_error:#}")),
            (Ok(_), Ok(false)) => Some("Zed could not reconnect to the remote server".to_string()),
            (Ok(_), Ok(true)) => None,
        };
        if let Some(failure) = failure {
            log::warn!("zedlink: remote project reconnect failed: {failure}");
            state
                .workspaces
                .open_errors
                .borrow_mut()
                .insert(project_id, failure.chars().take(512).collect());
        }
    })
    .detach();
    Ok(())
}

fn load_thread_in_workspace(
    workspace: &Entity<Workspace>,
    metadata: ThreadMetadata,
    window: &mut gpui::Window,
    cx: &mut App,
) {
    let load = move |panel: Entity<AgentPanel>, window: &mut gpui::Window, cx: &mut App| {
        panel.update(cx, |panel, cx| {
            panel.load_agent_thread(
                Agent::from(metadata.agent_id.clone()),
                metadata.thread_id,
                Some(metadata.folder_paths().clone()),
                metadata.title(),
                false,
                AgentThreadSource::Sidebar,
                window,
                cx,
            );
        });
    };
    if let Some(panel) = workspace.read(cx).panel::<AgentPanel>(cx) {
        load(panel, window, cx);
        return;
    }
    let weak_workspace = workspace.downgrade();
    let mut async_window_cx = window.to_async(cx);
    cx.spawn(async move |_| {
        let panel = AgentPanel::load(weak_workspace.clone(), async_window_cx.clone()).await?;
        weak_workspace.update_in(&mut async_window_cx, |workspace, window, cx| {
            let panel = workspace.panel::<AgentPanel>(cx).unwrap_or_else(|| {
                workspace.add_panel(panel.clone(), window, cx);
                panel
            });
            load(panel, window, cx);
        })?;
        anyhow::Ok(())
    })
    .detach_and_log_err(cx);
}

pub(super) fn thread_open(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    if !params_contain_only(&request.params, &["instance_id", "epoch", "thread_id"]) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let Some(session_id) = request
        .params
        .get("thread_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return error(&request.request_id, "INVALID_REQUEST");
    };
    // A copy left in a disconnected project does not count: the project is reconnected.
    let loaded = loaded_thread_views(None, cx)
        .into_iter()
        .any(|(thread, _)| {
            let thread = thread.read(cx);
            thread.session_id().to_string() == session_id
                && !thread.project().read(cx).is_disconnected(cx)
        });
    state
        .workspaces
        .pending_thread_exposures
        .borrow_mut()
        .insert(session_id.to_string());
    if loaded {
        return success(&request.request_id, json!({ "outcome": "loaded" }));
    }
    match load_saved_thread(session_id, cx) {
        Ok(()) => success(&request.request_id, json!({ "outcome": "loading" })),
        Err(code) => {
            if code == "THREAD_NOT_FOUND" {
                state
                    .workspaces
                    .pending_thread_exposures
                    .borrow_mut()
                    .remove(session_id);
            }
            error(&request.request_id, code)
        }
    }
}

/// Loads a saved thread into a live workspace of its project: reconnects a disconnected
/// SSH project, or opens the project first.
pub(super) fn load_saved_thread(session_id: &str, cx: &mut App) -> Result<(), &'static str> {
    let Some(metadata) = ThreadMetadataStore::try_global(cx).and_then(|store| {
        store
            .read(cx)
            .entry_by_session(&acp::SessionId::new(session_id.to_string()))
            .cloned()
    }) else {
        return Err("THREAD_NOT_FOUND");
    };

    let host = metadata.remote_connection.clone();
    let folder_paths = metadata.folder_paths().clone();
    let (live, dead): (Vec<_>, Vec<_>) = open_workspaces(cx)
        .into_iter()
        .filter(|workspace| {
            let workspace = workspace.read(cx);
            workspace.project().read(cx).remote_connection_options(cx) == host.as_ref()
                && PathList::new(&workspace.root_paths(cx)) == folder_paths
        })
        .partition(|workspace| !workspace.read(cx).project().read(cx).is_disconnected(cx));
    if let (None, Some(dead)) = (live.first(), dead.first()) {
        let id = project_id(&host_id(host.as_ref()), folder_paths.paths());
        return reconnect_workspace(id, dead, Some(metadata), cx);
    }
    if let Some(workspace) = live.into_iter().next() {
        let window = multi_workspace_windows(cx).into_iter().find(|window| {
            window.read(cx).is_ok_and(|multi_workspace| {
                multi_workspace
                    .workspaces()
                    .any(|candidate| candidate == &workspace)
            })
        });
        let Some(window) = window else {
            return Err("WORKSPACE_UNAVAILABLE");
        };
        return window
            .update(cx, |_, window, cx| {
                load_thread_in_workspace(&workspace, metadata, window, cx)
            })
            .map_err(|_| "WORKSPACE_UNAVAILABLE");
    }

    let id = project_id(&host_id(host.as_ref()), folder_paths.paths());
    open_workspace(id, folder_paths, host, Some(metadata), cx)
}

/// Exposes threads that a client asked to open once Zed has loaded them.
pub(super) fn expose_requested_threads(state: &Rc<ProbeState>, cx: &mut App) {
    if state
        .workspaces
        .pending_thread_exposures
        .borrow()
        .is_empty()
    {
        return;
    }
    for (thread, _) in loaded_thread_views(None, cx) {
        let id = thread.read(cx).session_id().to_string();
        if state
            .workspaces
            .pending_thread_exposures
            .borrow_mut()
            .remove(&id)
        {
            expose_thread(state, &thread, cx);
        }
    }
}

pub(super) fn host_add(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    if !params_contain_only(&request.params, &["instance_id", "epoch", "command"]) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let Some(command) = request
        .params
        .get("command")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|command| !command.is_empty() && command.len() <= 1024)
    else {
        return error(&request.request_id, "INVALID_REQUEST");
    };
    let Ok(options) = SshConnectionOptions::parse_command_line(command) else {
        return error(&request.request_id, "INVALID_COMMAND");
    };
    // A paired device may only name a destination. Options such as
    // `-o ProxyCommand=...` would let it run arbitrary commands on this computer.
    let has_options = options.args.as_ref().is_some_and(|args| !args.is_empty())
        || options.port_forwards.is_some();
    let safe_destination = [Some(options.host.to_string()), options.username.clone()]
        .into_iter()
        .flatten()
        .all(|value| is_safe_destination_part(&value));
    if has_options || !safe_destination {
        return error(&request.request_id, "INVALID_COMMAND");
    }
    let options_value = RemoteConnectionOptions::Ssh(options.clone());
    let id = host_id(Some(&options_value));
    let known = collect_hosts(&state.workspaces, cx)
        .iter()
        .any(|host| host.id == id);
    if !known {
        state
            .workspaces
            .added_hosts
            .borrow_mut()
            .push(options.clone());
        let fs = workspace::AppState::global(cx).fs.clone();
        settings::update_settings_file(fs, cx, move |settings, _| {
            settings
                .remote
                .ssh_connections
                .get_or_insert_with(Default::default)
                .push(settings::SshConnection {
                    host: options.host.to_string(),
                    username: options.username,
                    port: options.port,
                    args: options.args.unwrap_or_default(),
                    projects: Default::default(),
                    nickname: None,
                    upload_binary_over_ssh: None,
                    port_forwards: options.port_forwards,
                    connection_timeout: options.connection_timeout,
                });
        });
    }
    success(&request.request_id, json!({ "host_id": id }))
}

fn is_safe_destination_part(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('-')
        && value
            .chars()
            .all(|character| character.is_alphanumeric() || "._-:%".contains(character))
}

pub(super) fn host_directory(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    if !params_contain_only(
        &request.params,
        &["instance_id", "epoch", "host_id", "path"],
    ) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let (Some(host_id), Some(path)) = (
        request.params.get("host_id").and_then(Value::as_str),
        request
            .params
            .get("path")
            .and_then(Value::as_str)
            .filter(|path| !path.is_empty() && path.len() <= 4096),
    ) else {
        return error(&request.request_id, "INVALID_REQUEST");
    };
    if !(path == "~" || path.starts_with("~/") || Path::new(path).is_absolute()) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let key = (host_id.to_string(), path.to_string());
    let record = state.workspaces.directories.borrow_mut().remove(&key);
    match record {
        Some(DirectoryRecord::Ready { path, entries }) => {
            return success(
                &request.request_id,
                json!({ "state": "ready", "path": path, "entries": entries }),
            );
        }
        Some(DirectoryRecord::Failed) => {
            return error(&request.request_id, "DIRECTORY_UNAVAILABLE");
        }
        Some(DirectoryRecord::Loading) => {
            state
                .workspaces
                .directories
                .borrow_mut()
                .insert(key, DirectoryRecord::Loading);
            return success(&request.request_id, json!({ "state": "loading" }));
        }
        None => {}
    }
    let Some(options) = host_options(&state.workspaces, host_id, cx) else {
        return error(&request.request_id, "HOST_UNAVAILABLE");
    };
    let Some(state) = probe_state(cx) else {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    };

    let Some(options) = options else {
        let fs = workspace::AppState::global(cx).fs.clone();
        let expanded = match path.strip_prefix('~') {
            Some(rest) => util::paths::home_dir().join(rest.trim_start_matches('/')),
            None => PathBuf::from(path),
        };
        let listing = cx.background_spawn(async move {
            let mut entries = Vec::new();
            let mut children = fs.read_dir(&expanded).await?;
            while let Some(child) = children.next().await {
                let child = child?;
                if let Some(name) = child.file_name() {
                    entries.push((name.to_string_lossy().into_owned(), fs.is_dir(&child).await));
                }
            }
            anyhow::Ok((expanded.to_string_lossy().into_owned(), entries))
        });
        start_directory_load(&state, key, listing, cx);
        return success(&request.request_id, json!({ "state": "loading" }));
    };

    let project = browse_project(&state, host_id, &options, cx);
    let Some(project) = project else {
        return match state.workspaces.browse_projects.borrow().get(host_id) {
            Some(BrowseConnection::Failed) => {
                state
                    .workspaces
                    .browse_projects
                    .borrow_mut()
                    .remove(host_id);
                error(&request.request_id, "HOST_UNAVAILABLE")
            }
            _ => success(&request.request_id, json!({ "state": "connecting" })),
        };
    };
    let resolve = project.read(cx).resolve_abs_path(path, cx);
    let listing = cx.spawn(async move |cx| {
        let resolved = resolve
            .await
            .and_then(|resolved| resolved.into_abs_path())
            .ok_or_else(|| anyhow!("directory not found"))?;
        let items = project
            .update(cx, |project, cx| {
                project.list_directory(resolved.clone(), cx)
            })
            .await?;
        anyhow::Ok((
            resolved,
            items
                .into_iter()
                .filter_map(|item| {
                    let name = item.path.file_name()?.to_string_lossy().into_owned();
                    Some((name, item.is_dir))
                })
                .collect::<Vec<_>>(),
        ))
    });
    start_directory_load(&state, key, listing, cx);
    success(&request.request_id, json!({ "state": "loading" }))
}

fn start_directory_load(
    state: &Rc<ProbeState>,
    key: (String, String),
    listing: Task<Result<(String, Vec<(String, bool)>)>>,
    cx: &mut App,
) {
    state
        .workspaces
        .directories
        .borrow_mut()
        .insert(key.clone(), DirectoryRecord::Loading);
    let state = state.clone();
    cx.spawn(async move |_| {
        let record = match listing.await {
            Ok((path, mut entries)) => {
                entries.sort_by(|left, right| {
                    right
                        .1
                        .cmp(&left.1)
                        .then_with(|| left.0.to_lowercase().cmp(&right.0.to_lowercase()))
                });
                entries.truncate(MAX_DIRECTORY_ENTRIES);
                DirectoryRecord::Ready {
                    path,
                    entries: entries
                        .into_iter()
                        .map(|(name, is_dir)| json!({ "name": name, "is_dir": is_dir }))
                        .collect(),
                }
            }
            Err(listing_error) => {
                log::warn!("ZedLink directory listing failed: {listing_error:#}");
                DirectoryRecord::Failed
            }
        };
        state
            .workspaces
            .directories
            .borrow_mut()
            .insert(key, record);
    })
    .detach();
}

/// Mirrors Zed's remote project picker: browsing a host needs a live connection,
/// so reuse an open workspace on that host or connect with Zed's own modal.
fn browse_project(
    state: &Rc<ProbeState>,
    host_id: &str,
    options: &RemoteConnectionOptions,
    cx: &mut App,
) -> Option<Entity<project::Project>> {
    let open_project = open_workspaces(cx).into_iter().find_map(|workspace| {
        let project = workspace.read(cx).project().clone();
        let matches = project
            .read(cx)
            .remote_connection_options(cx)
            .is_some_and(|candidate| candidate.identity() == options.identity());
        (matches && !project.read(cx).is_disconnected(cx)).then_some(project)
    });
    if open_project.is_some() {
        return open_project;
    }
    match state.workspaces.browse_projects.borrow().get(host_id) {
        Some(BrowseConnection::Ready(project)) if !project.read(cx).is_disconnected(cx) => {
            return Some(project.clone());
        }
        Some(BrowseConnection::Connecting) | Some(BrowseConnection::Failed) => return None,
        _ => {}
    }
    let window = cx
        .active_window()
        .and_then(|window| window.downcast::<MultiWorkspace>())
        .or_else(|| multi_workspace_windows(cx).into_iter().next())?;
    state
        .workspaces
        .browse_projects
        .borrow_mut()
        .insert(host_id.to_string(), BrowseConnection::Connecting);
    let cleanup = (state.clone(), host_id.to_string());
    let host_id = host_id.to_string();
    let options = options.clone();
    let state = state.clone();
    let started = window.update(cx, |multi_workspace, window, cx| {
        let modal_workspace = multi_workspace.workspace().clone();
        let app_state = modal_workspace.read(cx).app_state().clone();
        let connect = remote_connection::connect_with_modal(&modal_workspace, options, window, cx);
        cx.spawn_in(window, async move |_, cx| {
            let client = connect.await;
            remote_connection::dismiss_connection_modal(&modal_workspace, cx);
            let record = match client {
                Ok(Some(client)) => cx.update(|_, cx| {
                    BrowseConnection::Ready(project::Project::remote(
                        client,
                        app_state.client.clone(),
                        app_state.node_runtime.clone(),
                        app_state.user_store.clone(),
                        app_state.languages.clone(),
                        app_state.fs.clone(),
                        true,
                        cx,
                    ))
                })?,
                Ok(None) => BrowseConnection::Failed,
                Err(connect_error) => {
                    log::warn!("ZedLink host connection failed: {connect_error:#}");
                    BrowseConnection::Failed
                }
            };
            state
                .workspaces
                .browse_projects
                .borrow_mut()
                .insert(host_id, record);
            anyhow::Ok(())
        })
        .detach_and_log_err(cx);
    });
    if started.is_err() {
        let (state, host_id) = cleanup;
        state
            .workspaces
            .browse_projects
            .borrow_mut()
            .remove(&host_id);
    }
    None
}
