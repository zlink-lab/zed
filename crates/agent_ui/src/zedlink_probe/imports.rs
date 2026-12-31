//! `import.scan`, `import.run`, `history.list` and `thread.reload`: Zed's "Import External
//! Agent Threads" window and thread history, driven from a paired device.
//!
//! Listing and saving sessions is the code of the desktop window itself, so a thread imported
//! from the phone is the same thread the window would have imported.

use std::time::Instant;

use collections::HashSet;
use project::AgentId;

use super::workspaces::{self, open_workspaces};
use super::*;
use crate::thread_import::{
    AgentImportStatus, SessionByAgent, channels_with_threads, collect_importable_threads,
    count_importable_threads_by_agent, fetch_sessions_for_agent,
    import_threads_from_other_channels,
};

/// An agent that does not answer `session/list` by then is reported as failed.
const SCAN_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_HISTORY_PAGE: usize = 100;
const DEFAULT_HISTORY_PAGE: usize = 50;
const MAX_TITLE_CHARS: usize = 200;
/// How long `thread.reload` waits for the released thread to close its agent session.
const RELOAD_DELAY: Duration = Duration::from_millis(500);

#[derive(Default)]
pub(super) struct ImportState {
    scan: RefCell<Option<Scan>>,
    next_scan: Cell<u64>,
}

struct Scan {
    id: String,
    /// `project_id` the scan is limited to.
    scope: Option<String>,
    started: Instant,
    agents: Vec<ScanAgent>,
    /// Hosts with no open project: no agent runs there to ask.
    closed_hosts: Vec<(String, String)>,
    /// Other Zed release channels that have threads; `None` until looked up.
    other_channels: Option<Vec<String>>,
}

struct ScanAgent {
    host_id: String,
    host_label: String,
    agent_id: AgentId,
    name: String,
    state: ScanAgentState,
}

enum ScanAgentState {
    Loading,
    Ready(Vec<SessionByAgent>),
    Unsupported,
    Failed(String),
}

impl Scan {
    fn is_loading(&self) -> bool {
        self.started.elapsed() < SCAN_TIMEOUT
            && (self.other_channels.is_none()
                || self
                    .agents
                    .iter()
                    .any(|agent| matches!(agent.state, ScanAgentState::Loading)))
    }

    fn value(&self, cx: &App) -> Value {
        let existing = saved_session_ids(cx);
        let loading = self.is_loading();
        let mut hosts: Vec<(String, String, Vec<Value>)> = Vec::new();
        for agent in &self.agents {
            let (status, importable, total, failure) = match &agent.state {
                ScanAgentState::Loading if loading => ("loading", 0, 0, None),
                ScanAgentState::Loading => ("error", 0, 0, Some("The agent did not answer")),
                ScanAgentState::Unsupported => ("unsupported", 0, 0, None),
                ScanAgentState::Failed(failure) => ("error", 0, 0, Some(failure.as_str())),
                ScanAgentState::Ready(sessions) => (
                    "ready",
                    importable_count(sessions, &existing),
                    importable_count(sessions, &HashSet::default()),
                    None,
                ),
            };
            let value = json!({
                "agent_id": agent.agent_id.to_string(),
                "name": agent.name,
                "status": status,
                "importable": importable,
                "total": total,
                "error": failure,
            });
            match hosts.iter_mut().find(|(id, ..)| *id == agent.host_id) {
                Some((_, _, agents)) => agents.push(value),
                None => hosts.push((
                    agent.host_id.clone(),
                    agent.host_label.clone(),
                    vec![value],
                )),
            }
        }
        json!({
            "state": if loading { "loading" } else { "ready" },
            "scan_id": self.id,
            "project_id": self.scope,
            "hosts": hosts
                .into_iter()
                .map(|(host_id, label, agents)| {
                    json!({"host_id": host_id, "label": label, "agents": agents})
                })
                .collect::<Vec<_>>(),
            "closed_hosts": self
                .closed_hosts
                .iter()
                .map(|(host_id, label)| json!({"host_id": host_id, "label": label}))
                .collect::<Vec<_>>(),
            "other_channels": self.other_channels.clone().unwrap_or_default(),
        })
    }
}

fn importable_count(sessions: &[SessionByAgent], existing: &HashSet<acp::SessionId>) -> usize {
    count_importable_threads_by_agent(sessions, existing)
        .values()
        .sum()
}

fn saved_session_ids(cx: &App) -> HashSet<acp::SessionId> {
    ThreadMetadataStore::global(cx)
        .read(cx)
        .entries()
        .filter_map(|metadata| metadata.session_id.clone())
        .collect()
}

/// Whether one of `folders` is a project folder or lies inside one.
fn in_scope(folders: &[PathBuf], scope: &[PathBuf]) -> bool {
    folders
        .iter()
        .any(|folder| scope.iter().any(|root| folder.starts_with(root)))
}

pub(super) fn import_scan(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    if !params_contain_only(
        &request.params,
        &["instance_id", "epoch", "project_id", "scan_id"],
    ) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let project_id = request.params.get("project_id").and_then(Value::as_str);
    if let Some(scan_id) = request.params.get("scan_id").and_then(Value::as_str) {
        return match state.workspaces.imports.scan.borrow().as_ref() {
            Some(scan) if scan.id == scan_id => success(&request.request_id, scan.value(cx)),
            _ => error(&request.request_id, "IMPORT_SCAN_EXPIRED"),
        };
    }
    // A second request while the agents are still answering must not start them again.
    if let Some(scan) = state.workspaces.imports.scan.borrow().as_ref()
        && scan.scope.as_deref() == project_id
        && scan.is_loading()
    {
        return success(&request.request_id, scan.value(cx));
    }
    match start_scan(project_id, state, cx) {
        Ok(()) => match state.workspaces.imports.scan.borrow().as_ref() {
            Some(scan) => success(&request.request_id, scan.value(cx)),
            None => error(&request.request_id, "INSTANCE_UNAVAILABLE"),
        },
        Err(code) => error(&request.request_id, code),
    }
}

fn start_scan(
    project_id: Option<&str>,
    state: &ProbeState,
    cx: &mut App,
) -> std::result::Result<(), &'static str> {
    let Some(state_handle) = workspaces::probe_state(cx) else {
        return Err("INSTANCE_UNAVAILABLE");
    };
    let scope = match project_id {
        Some(project_id) => Some(
            workspaces::project_location(project_id, state, cx).ok_or("INVALID_REQUEST")?,
        ),
        None => None,
    };

    // One open project per host: its agents see every session stored on that machine.
    let mut sources = Vec::new();
    let mut covered = HashSet::default();
    for workspace in open_workspaces(cx) {
        let workspace = workspace.read(cx);
        let project = workspace.project().read(cx);
        if project.is_disconnected(cx) {
            continue;
        }
        let options = project.remote_connection_options(cx);
        let host_id = workspaces::host_id(options);
        if scope
            .as_ref()
            .is_some_and(|(scope_host, _)| *scope_host != host_id)
        {
            continue;
        }
        let Some(panel) = workspace.panel::<AgentPanel>(cx) else {
            continue;
        };
        if !covered.insert(host_id.clone()) {
            continue;
        }
        let store = panel.read(cx).connection_store().clone();
        let agent_server_store = project.agent_server_store().clone();
        sources.push((
            host_id,
            workspaces::host_label(options),
            store,
            agent_server_store,
        ));
    }

    let closed_hosts = workspaces::known_hosts(state, cx)
        .into_iter()
        .filter(|(host_id, _)| !covered.contains(host_id))
        .filter(|(host_id, _)| {
            scope
                .as_ref()
                .is_none_or(|(scope_host, _)| scope_host == host_id)
        })
        .collect::<Vec<_>>();

    let scan_number = state.workspaces.imports.next_scan.get() + 1;
    state.workspaces.imports.next_scan.set(scan_number);
    let scan_id = format!("scan-{scan_number}");

    let existing = saved_session_ids(cx);
    let mut agents = Vec::new();
    let mut fetches = Vec::new();
    for (host_id, host_label, store, agent_server_store) in sources {
        let mut host_agents = agent_server_store
            .read(cx)
            .external_agents()
            .map(|agent_id| {
                let name = agent_server_store
                    .read(cx)
                    .agent_display_name(agent_id)
                    .or_else(|| {
                        project::AgentRegistryStore::try_global(cx).and_then(|registry| {
                            registry
                                .read(cx)
                                .agent(agent_id)
                                .map(|agent| agent.name().clone())
                        })
                    })
                    .map_or_else(|| agent_id.to_string(), |name| name.to_string());
                (agent_id.clone(), name)
            })
            .collect::<Vec<_>>();
        host_agents.sort_by_key(|(_, name)| name.to_lowercase());
        for (agent_id, name) in host_agents {
            fetches.push((agents.len(), agent_id.clone(), store.clone()));
            agents.push(ScanAgent {
                host_id: host_id.clone(),
                host_label: host_label.clone(),
                agent_id,
                name,
                state: ScanAgentState::Loading,
            });
        }
    }

    state.workspaces.imports.scan.replace(Some(Scan {
        id: scan_id.clone(),
        scope: project_id.map(str::to_string),
        started: Instant::now(),
        agents,
        closed_hosts,
        // Other channels are only offered for the whole server, as in Zed's sidebar.
        other_channels: scope.is_some().then(Vec::new),
    }));

    let scope_paths = scope.map(|(_, paths)| paths);
    for (index, agent_id, store) in fetches {
        let task = fetch_sessions_for_agent(agent_id, existing.clone(), vec![store], cx);
        let state = state_handle.clone();
        let scan_id = scan_id.clone();
        let scope_paths = scope_paths.clone();
        cx.spawn(async move |_cx| {
            let result = task.await;
            let mut scan = state.workspaces.imports.scan.borrow_mut();
            let Some(scan) = scan.as_mut().filter(|scan| scan.id == scan_id) else {
                return;
            };
            let Some(agent) = scan.agents.get_mut(index) else {
                return;
            };
            agent.state = match result.status {
                AgentImportStatus::Ready { .. } => {
                    let mut sessions = result.sessions_by_agent;
                    if let Some(scope) = scope_paths {
                        for group in &mut sessions {
                            group.sessions.retain(|session| {
                                session
                                    .work_dirs
                                    .as_ref()
                                    .is_some_and(|dirs| in_scope(dirs.paths(), &scope))
                            });
                        }
                    }
                    ScanAgentState::Ready(sessions)
                }
                AgentImportStatus::Unsupported => ScanAgentState::Unsupported,
                AgentImportStatus::Error(failure) => {
                    ScanAgentState::Failed(failure.chars().take(MAX_TITLE_CHARS).collect())
                }
                AgentImportStatus::Loading => ScanAgentState::Loading,
            };
        })
        .detach();
    }

    if project_id.is_none() {
        let channels = channels_with_threads(cx);
        cx.spawn(async move |_cx| {
            let channels = channels.await;
            let mut scan = state_handle.workspaces.imports.scan.borrow_mut();
            if let Some(scan) = scan.as_mut().filter(|scan| scan.id == scan_id) {
                scan.other_channels =
                    Some(channels.iter().map(|channel| channel.to_string()).collect());
            }
        })
        .detach();
    }
    Ok(())
}

pub(super) fn import_run(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    if !params_contain_only(
        &request.params,
        &["instance_id", "epoch", "scan_id", "agents", "other_channels"],
    ) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let (Some(scan_id), Some(selections)) = (
        request.params.get("scan_id").and_then(Value::as_str),
        request.params.get("agents").and_then(Value::as_array),
    ) else {
        return error(&request.request_id, "INVALID_REQUEST");
    };
    let other_channels = request.params.get("other_channels") == Some(&Value::Bool(true));
    let selected = {
        let scan = state.workspaces.imports.scan.borrow();
        let Some(scan) = scan.as_ref().filter(|scan| scan.id == scan_id) else {
            return error(&request.request_id, "IMPORT_SCAN_EXPIRED");
        };
        let mut selected = Vec::new();
        for selection in selections {
            let (Some(host_id), Some(agent_id)) = (
                selection.get("host_id").and_then(Value::as_str),
                selection.get("agent_id").and_then(Value::as_str),
            ) else {
                return error(&request.request_id, "INVALID_REQUEST");
            };
            let Some(ScanAgentState::Ready(sessions)) = scan
                .agents
                .iter()
                .find(|agent| agent.host_id == host_id && agent.agent_id.as_ref() == agent_id)
                .map(|agent| &agent.state)
            else {
                return error(&request.request_id, "INVALID_REQUEST");
            };
            selected.extend(sessions.iter().cloned());
        }
        selected
    };

    let threads = collect_importable_threads(selected, saved_session_ids(cx));
    let imported = threads.len();
    ThreadMetadataStore::global(cx).update(cx, |store, cx| store.save_all(threads, cx));
    if other_channels && let Some(workspace) = open_workspaces(cx).into_iter().next() {
        workspace.update(cx, |workspace, cx| {
            import_threads_from_other_channels(workspace, cx);
        });
    }
    log::info!("zedlink: imported {imported} threads");
    success(&request.request_id, json!({ "imported": imported }))
}

pub(super) fn history_list(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    if !params_contain_only(
        &request.params,
        &[
            "instance_id",
            "epoch",
            "project_id",
            "query",
            "offset",
            "limit",
        ],
    ) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let scope = match request.params.get("project_id").and_then(Value::as_str) {
        Some(project_id) => match workspaces::project_location(project_id, state, cx) {
            Some(location) => Some(location),
            None => return error(&request.request_id, "INVALID_REQUEST"),
        },
        None => None,
    };
    let query = request
        .params
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    let offset = request
        .params
        .get("offset")
        .and_then(Value::as_u64)
        .and_then(|offset| usize::try_from(offset).ok())
        .unwrap_or(0);
    let limit = request
        .params
        .get("limit")
        .and_then(Value::as_u64)
        .and_then(|limit| usize::try_from(limit).ok())
        .unwrap_or(DEFAULT_HISTORY_PAGE)
        .clamp(1, MAX_HISTORY_PAGE);

    let loaded = loaded_thread_views(None, cx)
        .into_iter()
        .map(|(thread, _)| thread.read(cx).session_id().to_string())
        .collect::<HashSet<_>>();
    let store = ThreadMetadataStore::global(cx).read(cx);
    let mut matching = store
        .entries()
        .filter(|metadata| metadata.session_id.is_some() && !metadata.is_draft())
        .filter(|metadata| {
            let folders = metadata.folder_paths().paths();
            if folders.is_empty() {
                return false;
            }
            if let Some((host_id, scope)) = &scope {
                if workspaces::host_id(metadata.remote_connection.as_ref()) != *host_id {
                    return false;
                }
                // Threads of a linked git worktree belong to the main project.
                if !in_scope(folders, scope)
                    && !in_scope(metadata.main_worktree_paths().paths(), scope)
                {
                    return false;
                }
            }
            query.is_empty()
                || metadata
                    .title()
                    .is_some_and(|title| title.to_lowercase().contains(&query))
                || folders
                    .iter()
                    .any(|folder| folder.to_string_lossy().to_lowercase().contains(&query))
        })
        .cloned()
        .collect::<Vec<_>>();
    matching.sort_by(|left, right| {
        right.updated_at.cmp(&left.updated_at).then_with(|| {
            left.session_id
                .as_ref()
                .map(|id| id.0.clone())
                .cmp(&right.session_id.as_ref().map(|id| id.0.clone()))
        })
    });
    let total = matching.len();
    let threads = matching
        .into_iter()
        .skip(offset)
        .take(limit)
        .filter_map(|metadata| {
            let session_id = metadata.session_id.as_ref()?.to_string();
            let paths = metadata.folder_paths().paths();
            // Only this computer's disk can be checked without asking the remote server.
            let folder_missing = metadata.remote_connection.is_none()
                && !paths.iter().any(|path| path.is_dir());
            Some(json!({
                "folder_missing": folder_missing,
                "thread_id": session_id,
                "title": metadata
                    .title()
                    .map(|title| title.chars().take(MAX_TITLE_CHARS).collect::<String>()),
                "agent_id": metadata.agent_id.to_string(),
                "agent_name": workspaces::saved_thread_agent_name(&metadata.agent_id, cx),
                "host_id": workspaces::host_id(metadata.remote_connection.as_ref()),
                "host_label": workspaces::host_label(metadata.remote_connection.as_ref()),
                "paths": paths
                    .iter()
                    .map(|path| path.to_string_lossy())
                    .collect::<Vec<_>>(),
                "updated_at": metadata.updated_at.to_rfc3339(),
                "archived": metadata.archived,
                "loaded": loaded.contains(&session_id),
            }))
        })
        .collect::<Vec<_>>();
    let next_offset = (offset + threads.len() < total).then_some(offset + threads.len());
    success(
        &request.request_id,
        json!({ "threads": threads, "total": total, "next_offset": next_offset }),
    )
}

/// Reads a loaded thread again from its agent. A session that is also driven outside Zed (a
/// terminal) is not streamed here, so this is how its newer messages appear.
pub(super) fn thread_reload(request: &ProbeRequest, state: &ProbeState, cx: &mut App) -> Value {
    if !matches_instance(request, state) {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    }
    if !params_contain_only(&request.params, &["instance_id", "epoch", "thread_id"]) {
        return error(&request.request_id, "INVALID_REQUEST");
    }
    let Some(session_id) = request.params.get("thread_id").and_then(Value::as_str) else {
        return error(&request.request_id, "INVALID_REQUEST");
    };
    let (thread, view) = match exposed_thread_entry(session_id, state, cx) {
        Ok(entry) => entry,
        Err(code) => return error(&request.request_id, code),
    };
    let Some(server_view) = view.read(cx).server_view.upgrade() else {
        return error(&request.request_id, "THREAD_NOT_LOADED");
    };
    let thread_id = server_view.read(cx).thread_id;
    {
        let thread = thread.read(cx);
        if !thread.connection().supports_load_session() {
            return error(&request.request_id, "UNSUPPORTED_CAPABILITY");
        }
        let server_view = server_view.read(cx);
        if !thread.is_idle_for_retention()
            || server_view.has_saved_input()
            || server_view.has_pending_selections()
        {
            return error(&request.request_id, "THREAD_BUSY");
        }
    }
    if !workspaces::is_saved_thread(session_id, cx) {
        return error(&request.request_id, "THREAD_NOT_FOUND");
    }
    let Some(state_handle) = workspaces::probe_state(cx) else {
        return error(&request.request_id, "INSTANCE_UNAVAILABLE");
    };
    drop((thread, view, server_view));

    for window in workspaces::multi_workspace_windows(cx) {
        let result = window.update(cx, |multi_workspace, window, cx| {
            let panels = multi_workspace
                .workspaces()
                .filter_map(|workspace| workspace.read(cx).panel::<AgentPanel>(cx))
                .collect::<Vec<_>>();
            for panel in panels {
                panel.update(cx, |panel, cx| {
                    panel.zedlink_release_thread(thread_id, window, cx)
                });
            }
        });
        if result.is_err() {
            return error(&request.request_id, "WORKSPACE_UNAVAILABLE");
        }
    }

    state
        .workspaces
        .pending_thread_exposures
        .borrow_mut()
        .insert(session_id.to_string());
    let session_id = session_id.to_string();
    cx.spawn(async move |cx| {
        cx.background_executor().timer(RELOAD_DELAY).await;
        cx.update(|cx| {
            if let Err(code) = workspaces::load_saved_thread(&session_id, cx) {
                log::warn!("zedlink: reloading a thread failed: {code}");
                state_handle
                    .workspaces
                    .pending_thread_exposures
                    .borrow_mut()
                    .remove(&session_id);
            }
        });
    })
    .detach();
    success(&request.request_id, json!({ "outcome": "reloading" }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paths(values: &[&str]) -> Vec<PathBuf> {
        values.iter().map(PathBuf::from).collect()
    }

    #[test]
    fn a_session_belongs_to_the_project_it_runs_in_or_below() {
        let scope = paths(&["/work/app", "/work/lib"]);
        assert!(in_scope(&paths(&["/work/app"]), &scope));
        assert!(in_scope(&paths(&["/work/lib/crates/core"]), &scope));
        assert!(in_scope(&paths(&["/elsewhere", "/work/app"]), &scope));
        assert!(!in_scope(&paths(&["/work"]), &scope));
        assert!(!in_scope(&paths(&["/work/app-old"]), &scope));
        assert!(!in_scope(&[], &scope));
    }
}
