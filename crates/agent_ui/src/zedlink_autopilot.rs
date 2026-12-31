//! ZedLink: autopilot and scheduled messages next to the Send button.
//!
//! The ZedLink gateway on this machine owns all of it, as it does for the phone apps, so
//! both show the same jobs. This asks the gateway over its private admin socket and keeps no
//! scheduling state of its own.

use std::{
    io::{BufRead as _, BufReader, Read as _, Write as _},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::Duration,
};

use acp_thread::AcpThread;
use agent_client_protocol::v2::schema::SessionId;
use chrono::{DateTime, Local, NaiveTime, TimeZone as _};
use editor::{Editor, EditorElement, EditorStyle};
use gpui::{
    App, AsyncWindowContext, Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable,
    Global, PromptLevel, Render, SharedString, Task, TextStyle, WeakEntity, Window,
};
use notifications::status_toast::StatusToast;
use serde::Deserialize;
use serde_json::{Value, json};
use settings::Settings as _;
use theme_settings::ThemeSettings;
use ui::{
    ContextMenu, Modal, ModalFooter, ModalHeader, PopoverMenu, PopoverMenuHandle, Section, Tooltip,
    prelude::*,
};
use util::ResultExt as _;
use workspace::{ModalView, Workspace};

use crate::message_editor::MessageEditor;
use crate::thread_metadata_store::ThreadMetadataStore;
use crate::{AgentPanel, AgentThreadSource};

const POLL_EVERY: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RESPONSE: u64 = 1024 * 1024;
/// The limits of the gateway.
const MAX_MESSAGES: usize = 10;
const MAX_CYCLES: u32 = 50;
const MAX_TEXT_BYTES: usize = 3000;
/// "Soon": just over the gateway's "in the future" requirement, as in the phone apps.
const SOON_SECONDS: i64 = 75;
const FIVE_HOURS: i64 = 5 * 3600;
/// Sent a little after a reset, so the message does not land in the old window.
const RESET_MARGIN: i64 = 120;
const PAUSE_CHOICES: [u32; 7] = [0, 5, 15, 30, 60, 180, 300];
const HOUR_CHOICES: [i64; 4] = [1, 2, 3, 5];

/// Where the gateway of this Zed listens. Present only while the ZedLink bridge runs.
#[derive(Clone)]
struct Gateway {
    admin_socket: PathBuf,
    probe_socket: PathBuf,
}

impl Global for Gateway {}

/// The bridge socket lives in `STATE/probe`, the gateway keeps its own in `STATE/gateway`.
pub(crate) fn register(probe_directory: &Path, cx: &mut App) {
    let Some(state_directory) = probe_directory.parent() else {
        return;
    };
    cx.set_global(Gateway {
        admin_socket: state_directory.join("gateway").join("admin.sock"),
        probe_socket: probe_directory.join("zedlink.sock"),
    });
}

#[derive(Clone, Debug, PartialEq)]
enum Failure {
    /// Nobody answers on the admin socket.
    Offline,
    /// The gateway is too old to serve the desktop.
    Outdated,
    Refused(String),
}

impl Failure {
    fn message(&self) -> SharedString {
        match self {
            Failure::Offline => "Gateway ZedLink не отвечает".into(),
            Failure::Outdated => "Обновите gateway ZedLink".into(),
            Failure::Refused(code) => match code.as_str() {
                "RATE_LIMITED" => "Слишком много запланированных сообщений".into(),
                "UNKNOWN_JOB" => "Этой задачи уже нет".into(),
                "UNKNOWN_TARGET" => "Gateway не настроен на этот Zed".into(),
                "INVALID_REQUEST" => "Gateway не принял запрос: проверьте текст и время".into(),
                "HANDOFF_AGENT_UNAVAILABLE" => "No other agent is available in this workspace.".into(),
                "HANDOFF_STILL_PENDING" => "Handoff is paused. Choose Continue with Another Agent again to resume.".into(),
                "HANDOFF_ZED_RESTARTED" => "Zed restarted during the handoff. Check the saved context and the new thread in the sidebar.".into(),
                other => format!("Gateway отклонил запрос: {other}").into(),
            },
        }
    }
}

fn parse_response(line: &str) -> Result<Value, Failure> {
    let mut response: Value = serde_json::from_str(line).map_err(|_| Failure::Outdated)?;
    if let Some(result) = response.get_mut("result") {
        return Ok(result.take());
    }
    match response["error"]["code"].as_str() {
        Some(code) => Err(Failure::Refused(code.to_owned())),
        // An older gateway answers any unknown admin command with a bare string.
        None => Err(Failure::Outdated),
    }
}

/// One blocking request; run it on the background executor.
fn call(gateway: &Gateway, method: &str, params: Value) -> Result<Value, Failure> {
    let request = json!({
        "method": "rpc",
        "rpc": method,
        "probe_socket": gateway.probe_socket,
        "params": params,
    });
    let exchange = || -> std::io::Result<String> {
        let mut stream = UnixStream::connect(&gateway.admin_socket)?;
        stream.set_read_timeout(Some(REQUEST_TIMEOUT))?;
        stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
        stream.write_all(format!("{request}\n").as_bytes())?;
        let mut line = String::new();
        BufReader::new(stream.take(MAX_RESPONSE)).read_line(&mut line)?;
        Ok(line)
    };
    parse_response(&exchange().map_err(|_| Failure::Offline)?)
}

#[derive(Clone, Debug, Deserialize)]
struct ThreadStatus {
    thread: ThreadFlags,
    /// The master switch of the autopilot.
    enabled: bool,
    /// Compaction and the move to a new thread after a limit stop, for all chats.
    /// `None` from a gateway that cannot do either.
    #[serde(default)]
    compact_enabled: Option<bool>,
    jobs: Vec<Job>,
}

#[derive(Clone, Debug, Deserialize)]
struct ThreadFlags {
    auto_continue: bool,
}

#[derive(Clone, Debug, Deserialize)]
struct Job {
    job_id: String,
    kind: String,
    at: i64,
    text: String,
    reason: String,
    #[serde(default)]
    sequence: Option<Sequence>,
}

#[derive(Clone, Debug, Deserialize)]
struct Sequence {
    messages: Vec<String>,
    cycles: u32,
    position: u32,
}

fn clock(at: i64, now: DateTime<Local>) -> String {
    let Some(time) = Local.timestamp_opt(at, 0).earliest() else {
        return "?".into();
    };
    if time.date_naive() == now.date_naive() {
        time.format("%H:%M").to_string()
    } else {
        time.format("%d.%m %H:%M").to_string()
    }
}

/// The next time the wall clock shows `HH:MM`.
fn next_clock_time(input: &str, now: DateTime<Local>) -> Option<i64> {
    let time = NaiveTime::parse_from_str(input.trim(), "%H:%M").ok()?;
    let mut date = now.date_naive();
    for _ in 0..2 {
        if let Some(candidate) = date.and_time(time).and_local_timezone(Local).earliest()
            && candidate > now
        {
            return Some(candidate.timestamp());
        }
        date = date.succ_opt()?;
    }
    None
}

fn excerpt(text: &str) -> String {
    const MAX: usize = 40;
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().count() <= MAX {
        line
    } else {
        format!("{}…", line.chars().take(MAX).collect::<String>())
    }
}

fn series_progress(sequence: &Sequence) -> String {
    let length = sequence.messages.len().max(1) as u32;
    format!(
        "круг {} из {}, сообщение {} из {}",
        (sequence.position / length + 1).min(sequence.cycles),
        sequence.cycles,
        sequence.position % length + 1,
        length
    )
}

fn job_label(job: &Job, now: DateTime<Local>) -> String {
    let time = clock(job.at, now);
    if job.kind == "warm" {
        return format!("{time} · прогрев кэша");
    }
    match &job.sequence {
        Some(sequence) => format!("{time} · серия, {}", series_progress(sequence)),
        None => format!("{time} · «{}»", excerpt(&job.text)),
    }
}

/// The line above the composer. Nothing to say while the autopilot is on and idle.
fn strip_text(status: &ThreadStatus, now: DateTime<Local>) -> Option<String> {
    let on = status.enabled && status.thread.auto_continue;
    let mut pending = status.jobs.iter().filter(|job| job.kind != "warm");
    let next = pending.next();
    if on && next.is_none() {
        return None;
    }
    let mut parts = vec![if on {
        "Автопилот включён".to_owned()
    } else {
        "Автопилот выключен".to_owned()
    }];
    if let Some(job) = next {
        let when = if job.at <= now.timestamp() {
            "как только чат освободится".to_owned()
        } else {
            format!("в {}", clock(job.at, now))
        };
        match &job.sequence {
            Some(sequence) => {
                parts.push(format!("серия: {}", series_progress(sequence)));
                parts.push(format!("следующее {when}"));
            }
            None if job.reason == "user" => {
                parts.push(format!("отправит «{}» {when}", excerpt(&job.text)));
            }
            None => parts.push(format!("продолжит {when}")),
        }
        let more = pending.count();
        if more > 0 {
            parts.push(format!("и ещё {more}"));
        }
    }
    Some(parts.join(" · "))
}

/// The running 5-hour window of the thread's agent, matched by name as the phone does.
fn five_hour_reset(limits: &Value, agent_id: &str, now: i64) -> Option<i64> {
    let name = agent_id.to_lowercase();
    let key = ["claude", "codex"]
        .into_iter()
        .find(|key| name.contains(key))?;
    limits["agents"]
        .as_array()?
        .iter()
        .find(|agent| agent["agent"] == key)?["windows"]
        .as_array()?
        .iter()
        .find(|window| window["kind"] == "five_hour" && window["reset"] != true)?["resets_at"]
        .as_i64()
        .filter(|reset| *reset > now)
}

/// `cycles` 1: right after the running window resets; 2: one window later (an estimate).
fn cycle_time(reset: i64, cycles: i64) -> i64 {
    reset + (cycles - 1) * FIVE_HOURS + RESET_MARGIN
}

fn check_message(text: &str) -> Result<(), &'static str> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        Err("Пустое сообщение")
    } else if text.len() > MAX_TEXT_BYTES {
        Err("Сообщение длиннее 3000 байт (около 1500 русских букв)")
    } else if trimmed.starts_with('/') && !trimmed.eq_ignore_ascii_case("/compact") {
        Err("Из команд запланировать можно только /compact")
    } else {
        Ok(())
    }
}

/// No messages means the gateway's own "continue" text.
fn schedule_params(
    thread_id: &str,
    at: i64,
    messages: &[String],
    cycles: u32,
    pause_minutes: u32,
) -> Value {
    let mut params = json!({"thread_id": thread_id, "at": at});
    match messages {
        [] => {}
        [message] if cycles == 1 => params["text"] = json!(message),
        _ => {
            params["messages"] = json!(messages);
            params["cycles"] = json!(cycles);
            params["pause_minutes"] = json!(pause_minutes);
        }
    }
    params
}

fn show_toast(workspace: &WeakEntity<Workspace>, message: SharedString, ok: bool, cx: &mut App) {
    workspace
        .update(cx, |workspace, cx| {
            let toast = StatusToast::new(message, cx, |toast, _cx| {
                let (icon, color) = if ok {
                    (IconName::Check, Color::Success)
                } else {
                    (IconName::Warning, Color::Warning)
                };
                toast.icon(Icon::new(icon).size(IconSize::Small).color(color))
            });
            workspace.toggle_status_toast(toast, cx);
        })
        .log_err();
}

#[derive(Deserialize)]
struct HandoffAgent {
    id: String,
    name: String,
}

pub fn add_handoff_menu_entry(
    menu: ContextMenu,
    session_id: String,
    workspace: WeakEntity<Workspace>,
    cx: &App,
) -> ContextMenu {
    let Some(gateway) = cx.try_global::<Gateway>().cloned() else {
        return menu;
    };
    menu.entry("Continue with Another Agent…", None, move |window, cx| {
        let workspace = workspace.clone();
        let gateway = gateway.clone();
        let session_id = session_id.clone();
        window
            .to_async(cx)
            .spawn(async move |cx| {
                match start_handoff(gateway, session_id, &workspace, cx).await {
                    Ok(()) => {}
                    Err(failure) => cx.update(|_, cx| {
                        show_toast(&workspace, failure.message(), false, cx);
                    })?,
                }
                anyhow::Ok(())
            })
            .detach_and_log_err(cx);
    })
}

async fn start_handoff(
    gateway: Gateway,
    source: String,
    workspace: &WeakEntity<Workspace>,
    cx: &mut AsyncWindowContext,
) -> Result<(), Failure> {
    let query = |params: Value, method: &'static str, cx: &AsyncWindowContext| {
        let gateway = gateway.clone();
        cx.background_executor()
            .spawn(async move { call(&gateway, method, params) })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let options = loop {
        let result = query(json!({"thread_id":source}), "thread.handoff.options", cx).await?;
        if result["agents"].is_array() {
            break result;
        }
        if !matches!(result["phase"].as_str(), Some("waiting" | "loading")) {
            return Err(Failure::Outdated);
        }
        if std::time::Instant::now() >= deadline {
            return Err(Failure::Refused("HANDOFF_STILL_PENDING".into()));
        }
        cx.background_executor()
            .timer(Duration::from_millis(700))
            .await;
    };
    let agents: Vec<HandoffAgent> =
        serde_json::from_value(options["agents"].clone()).map_err(|_| Failure::Outdated)?;
    if agents.is_empty() {
        return Err(Failure::Refused("HANDOFF_AGENT_UNAVAILABLE".into()));
    }
    let resumed = options["handoff"].is_object();
    let answers = agents
        .iter()
        .map(|agent| agent.name.as_str())
        .chain(["Cancel"])
        .collect::<Vec<_>>();
    let answer = cx.prompt(
        PromptLevel::Info,
        if resumed { "Resume thread handoff?" } else { "Continue with another agent?" },
        Some("Zed will save this conversation to .zlink/ctx, pause this thread, and start the selected agent in a new thread."),
        &answers,
    ).await.ok();
    let Some(agent) = answer.and_then(|answer| agents.get(answer)) else {
        return Ok(());
    };
    let params = json!({"thread_id":source, "agent_id":agent.id});
    for _ in 0..90 {
        let result = query(params.clone(), "thread.handoff", cx).await?;
        if result["phase"] == "ready" {
            let id = result["thread_id"].as_str().ok_or(Failure::Outdated)?;
            return workspace
                .update_in(cx, |workspace, window, cx| {
                    let session = SessionId::new(id.to_owned());
                    let metadata = ThreadMetadataStore::try_global(cx)
                        .and_then(|store| store.read(cx).entry_by_session(&session).cloned())
                        .ok_or_else(|| Failure::Refused("HANDOFF_THREAD_UNAVAILABLE".into()))?;
                    let panel = workspace
                        .focus_panel::<AgentPanel>(window, cx)
                        .ok_or_else(|| Failure::Refused("HANDOFF_THREAD_UNAVAILABLE".into()))?;
                    panel.update(cx, |panel, cx| {
                        panel.load_agent_thread(
                            crate::Agent::from(metadata.agent_id.clone()),
                            metadata.thread_id,
                            Some(metadata.folder_paths().clone()),
                            metadata.title(),
                            true,
                            AgentThreadSource::AgentPanel,
                            window,
                            cx,
                        );
                    });
                    Ok(())
                })
                .map_err(|_| Failure::Offline)?;
        }
        cx.background_executor()
            .timer(Duration::from_millis(700))
            .await;
    }
    Err(Failure::Refused("HANDOFF_STILL_PENDING".into()))
}

/// The button and its state for one thread.
pub(crate) struct AutopilotControl {
    gateway: Gateway,
    thread: WeakEntity<AcpThread>,
    thread_id: String,
    agent_id: String,
    message_editor: Entity<MessageEditor>,
    workspace: WeakEntity<Workspace>,
    /// `None` until the first answer.
    status: Option<Result<ThreadStatus, Failure>>,
    five_hour_reset: Option<i64>,
    menu_handle: PopoverMenuHandle<ContextMenu>,
    _poll: Task<()>,
}

impl AutopilotControl {
    /// `None` when this Zed has no ZedLink bridge.
    pub(crate) fn new(
        thread: &Entity<AcpThread>,
        agent_id: String,
        message_editor: Entity<MessageEditor>,
        workspace: WeakEntity<Workspace>,
        cx: &mut App,
    ) -> Option<Entity<Self>> {
        let gateway = cx.try_global::<Gateway>()?.clone();
        let thread_id = thread.read(cx).session_id().to_string();
        let thread = thread.downgrade();
        Some(cx.new(|cx| {
            let poll = cx.spawn(async move |this, cx| {
                loop {
                    let Ok(refresh) = this.update(cx, |this: &mut Self, cx| this.refresh(cx))
                    else {
                        break;
                    };
                    refresh.await;
                    cx.background_executor().timer(POLL_EVERY).await;
                }
            });
            Self {
                gateway,
                thread,
                thread_id,
                agent_id,
                message_editor,
                workspace,
                status: None,
                five_hour_reset: None,
                menu_handle: PopoverMenuHandle::default(),
                _poll: poll,
            }
        }))
    }

    fn refresh(&self, cx: &mut Context<Self>) -> Task<()> {
        let gateway = self.gateway.clone();
        let thread_id = self.thread_id.clone();
        let agent_id = self.agent_id.clone();
        let answer = cx.background_spawn(async move {
            let status = call(
                &gateway,
                "autopilot.thread",
                json!({"thread_id": thread_id}),
            )
            .and_then(|value| {
                serde_json::from_value::<ThreadStatus>(value).map_err(|_| Failure::Outdated)
            });
            let reset = status.is_ok().then(|| {
                let limits = call(&gateway, "limits.list", json!({})).ok()?;
                five_hour_reset(&limits, &agent_id, Local::now().timestamp())
            });
            (status, reset.flatten())
        });
        cx.spawn(async move |this, cx| {
            let (status, reset) = answer.await;
            this.update(cx, |this, cx| {
                this.status = Some(status);
                this.five_hour_reset = reset;
                cx.notify();
            })
            .log_err();
        })
    }

    /// Sends one change to the gateway and reads the state back.
    fn request(
        &self,
        method: &'static str,
        params: Value,
        cx: &mut Context<Self>,
    ) -> Task<Result<(), SharedString>> {
        let gateway = self.gateway.clone();
        let answer = cx.background_spawn(async move { call(&gateway, method, params) });
        cx.spawn(async move |this, cx| {
            let result = answer.await;
            if let Ok(refresh) = this.update(cx, |this, cx| this.refresh(cx)) {
                refresh.await;
            }
            result.map(|_| ()).map_err(|failure| failure.message())
        })
    }

    /// A request started from the menu, reported with a toast.
    fn request_and_report(
        &self,
        method: &'static str,
        params: Value,
        success: String,
        cx: &mut Context<Self>,
    ) {
        let request = self.request(method, params, cx);
        let workspace = self.workspace.clone();
        cx.spawn(async move |_, cx| {
            let result = request.await;
            cx.update(|cx| match result {
                Ok(()) => show_toast(&workspace, success.into(), true, cx),
                Err(message) => show_toast(&workspace, message, false, cx),
            });
        })
        .detach();
    }

    fn cancel_jobs(&self, job_ids: Vec<String>, cx: &mut Context<Self>) {
        let gateway = self.gateway.clone();
        let workspace = self.workspace.clone();
        let answer = cx.background_spawn(async move {
            let mut failures = Vec::new();
            for job_id in job_ids {
                if let Err(failure) = call(&gateway, "autopilot.cancel", json!({"job_id": job_id}))
                {
                    failures.push(failure);
                }
            }
            failures
        });
        cx.spawn(async move |this, cx| {
            let failures = answer.await;
            if let Ok(refresh) = this.update(cx, |this, cx| this.refresh(cx)) {
                refresh.await;
            }
            cx.update(|cx| {
                if let Some(failure) = failures.first() {
                    let message = format!(
                        "Не удалось отменить задач: {}. {}",
                        failures.len(),
                        failure.message()
                    );
                    show_toast(&workspace, message.into(), false, cx);
                } else {
                    show_toast(&workspace, "Все задачи отменены".into(), true, cx);
                }
            });
        })
        .detach();
    }

    fn composer_text(&self, cx: &App) -> String {
        self.message_editor.read(cx).text(cx).trim().to_owned()
    }

    /// Empties the composer once its text was scheduled, unless it changed meanwhile.
    fn clear_composer_if(&self, scheduled: &str, window: &mut Window, cx: &mut App) {
        if self.composer_text(cx) == scheduled {
            self.message_editor
                .update(cx, |editor, cx| editor.clear(window, cx));
        }
    }

    /// "Send later" from the menu: the composer's text, or "continue" when it is empty.
    fn send_at(&mut self, at: i64, window: &mut Window, cx: &mut Context<Self>) {
        let text = self.composer_text(cx);
        let messages = if text.is_empty() {
            Vec::new()
        } else {
            if let Err(message) = check_message(&text) {
                show_toast(&self.workspace, message.into(), false, cx);
                return;
            }
            vec![text.clone()]
        };
        let params = schedule_params(&self.thread_id, at, &messages, 1, 0);
        let request = self.request("autopilot.schedule", params, cx);
        let workspace = self.workspace.clone();
        let success = format!("Запланировано на {}", clock(at, Local::now()));
        cx.spawn_in(window, async move |this, cx| {
            let result = request.await;
            this.update_in(cx, |this, window, cx| match result {
                Ok(()) => {
                    if !text.is_empty() {
                        this.clear_composer_if(&text, window, cx);
                    }
                    show_toast(&workspace, success.into(), true, cx);
                }
                Err(message) => show_toast(&workspace, message, false, cx),
            })
            .log_err();
        })
        .detach();
    }

    fn open_modal(&mut self, series: bool, window: &mut Window, cx: &mut Context<Self>) {
        let control = cx.weak_entity();
        let draft = self.composer_text(cx);
        let reset = self.five_hour_reset;
        let workspace = self.workspace.clone();
        // After the menu has closed, or it takes the focus back from the modal.
        window.defer(cx, move |window, cx| {
            workspace
                .update(cx, |workspace, cx| {
                    workspace.toggle_modal(window, cx, |window, cx| {
                        ScheduleModal::new(control, series, draft, reset, window, cx)
                    });
                })
                .log_err();
        });
    }

    fn build_menu(&self, window: &mut Window, cx: &mut Context<Self>) -> Entity<ContextMenu> {
        let control = cx.weak_entity();
        let status = self.status.clone();
        let reset = self.five_hour_reset;
        let has_text = !self.composer_text(cx).is_empty();
        let thread_id = self.thread_id.clone();
        let exposed = crate::zedlink_probe::is_thread_exposed(&self.thread_id, cx);
        let thread = self.thread.clone();
        ContextMenu::build(window, cx, move |mut menu, _window, _cx| {
            let status = match status {
                Some(Ok(status)) => status,
                Some(Err(failure)) => return menu.label(failure.message()),
                None => return menu.label("Спрашиваю gateway…"),
            };
            if !exposed {
                return menu.label("Gateway не видит этот чат").entry(
                    "Открыть чат для gateway и телефона",
                    None,
                    move |_window, cx| {
                        if let Some(thread) = thread.upgrade() {
                            crate::zedlink_probe::toggle_thread_exposure(&thread, cx);
                        }
                    },
                );
            }
            let now = Local::now();

            let on = status.thread.auto_continue;
            menu = menu.toggleable_entry(
                "Автопилот в этом чате",
                on,
                IconPosition::End,
                None,
                {
                    let control = control.clone();
                    let thread_id = thread_id.clone();
                    move |_window, cx| {
                        let params = json!({"thread_id": thread_id, "auto_continue": !on});
                        let message = if on {
                            "Автопилот в этом чате выключен"
                        } else {
                            "Автопилот в этом чате включён"
                        };
                        control
                            .update(cx, |this, cx| {
                                this.request_and_report(
                                    "autopilot.thread",
                                    params,
                                    message.to_owned(),
                                    cx,
                                )
                            })
                            .log_err();
                    }
                },
            );
            if !status.enabled {
                menu = menu.label("Автопилот выключен целиком в настройках");
            }
            if let Some(compacts) = status.compact_enabled {
                let control = control.clone();
                menu = menu.toggleable_entry(
                    "Сжатие и новый тред при лимите (все чаты)",
                    compacts,
                    IconPosition::End,
                    None,
                    move |_window, cx| {
                        let params = json!({"compact_enabled": !compacts});
                        let message = if compacts {
                            "Сжатие и новый тред при лимите выключены"
                        } else {
                            "Сжатие и новый тред при лимите включены"
                        };
                        control
                            .update(cx, |this, cx| {
                                this.request_and_report(
                                    "autopilot.settings",
                                    params,
                                    message.to_owned(),
                                    cx,
                                )
                            })
                            .log_err();
                    },
                );
            }

            menu = menu.separator().header(if has_text {
                "Отправить текст из поля позже"
            } else {
                "Написать «продолжай» позже"
            });
            let mut times = vec![("Скоро, через минуту".to_owned(), None, SOON_SECONDS)];
            times
                .extend(HOUR_CHOICES.map(|hours| (format!("Через {hours} ч"), None, hours * 3600)));
            if let Some(reset) = reset {
                for (title, cycles) in [("После сброса лимита", 1), ("Через 2 цикла", 2)]
                {
                    let at = cycle_time(reset, cycles);
                    times.push((format!("{title}, в {}", clock(at, now)), Some(at), 0));
                }
            }
            for (label, at, delay) in times {
                let control = control.clone();
                menu = menu.entry(label, None, move |window, cx| {
                    // Delays count from the click, not from when the menu opened.
                    let at = at.unwrap_or_else(|| Local::now().timestamp() + delay);
                    control
                        .update(cx, |this, cx| this.send_at(at, window, cx))
                        .log_err();
                });
            }
            for (label, series) in [("В другое время…", false), ("Серия по кругу…", true)]
            {
                let control = control.clone();
                if series {
                    menu = menu.separator();
                }
                menu = menu.entry(label, None, move |window, cx| {
                    control
                        .update(cx, |this, cx| this.open_modal(series, window, cx))
                        .log_err();
                });
            }

            if !status.jobs.is_empty() {
                menu = menu.separator().header("Запланировано в этом чате");
                let job_ids = status
                    .jobs
                    .iter()
                    .map(|job| job.job_id.clone())
                    .collect::<Vec<_>>();
                let cancel_control = control.clone();
                menu = menu.entry("Отменить все", None, move |_window, cx| {
                    cancel_control
                        .update(cx, |this, cx| this.cancel_jobs(job_ids.clone(), cx))
                        .log_err();
                });
                for job in &status.jobs {
                    let control = control.clone();
                    let job_id = job.job_id.clone();
                    menu = menu.submenu(job_label(job, now), move |mut submenu, _, _| {
                        for (label, method, message) in [
                            ("Отправить сейчас", "autopilot.run_now", "Отправляю"),
                            ("Отменить", "autopilot.cancel", "Отменено"),
                        ] {
                            let control = control.clone();
                            let job_id = job_id.clone();
                            submenu = submenu.entry(label, None, move |_window, cx| {
                                let params = json!({"job_id": job_id});
                                control
                                    .update(cx, |this, cx| {
                                        this.request_and_report(
                                            method,
                                            params,
                                            message.to_owned(),
                                            cx,
                                        )
                                    })
                                    .log_err();
                            });
                        }
                        submenu
                    });
                }
            }
            menu
        })
    }

    /// The status line shown above the composer, if there is anything to say.
    pub(crate) fn render_strip(&self, cx: &App) -> Option<AnyElement> {
        let status = self.status.as_ref()?.as_ref().ok()?;
        let text = strip_text(status, Local::now())?;
        Some(
            h_flex()
                .w_full()
                .px_2()
                .py_1()
                .gap_1p5()
                .border_t_1()
                .border_color(cx.theme().colors().border)
                .child(
                    Icon::new(IconName::Clock)
                        .size(IconSize::XSmall)
                        .color(Color::Muted),
                )
                .child(
                    Label::new(text)
                        .size(LabelSize::Small)
                        .color(Color::Muted)
                        .truncate(),
                )
                .into_any_element(),
        )
    }
}

impl Render for AutopilotControl {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let (color, tooltip): (Color, SharedString) = match &self.status {
            Some(Ok(status)) if status.jobs.iter().any(|job| job.kind != "warm") => {
                (Color::Accent, "Автопилот и отложенные сообщения".into())
            }
            Some(Err(failure)) => (Color::Disabled, failure.message()),
            _ => (Color::Muted, "Автопилот и отложенные сообщения".into()),
        };
        let control = cx.weak_entity();
        PopoverMenu::new("zedlink-autopilot")
            .trigger_with_tooltip(
                IconButton::new("zedlink-autopilot-trigger", IconName::Clock)
                    .icon_size(IconSize::Small)
                    .icon_color(color),
                Tooltip::text(tooltip),
            )
            .menu(move |window, cx| {
                control
                    .update(cx, |this, cx| this.build_menu(window, cx))
                    .ok()
            })
            .with_handle(self.menu_handle.clone())
            .anchor(gpui::Anchor::BottomRight)
            .offset(gpui::Point {
                x: px(0.0),
                y: px(-2.0),
            })
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Start {
    Soon,
    Hours(i64),
    Cycle(i64),
    Clock,
}

/// "Send at another time" (one message) and the round-robin series.
struct ScheduleModal {
    control: WeakEntity<AutopilotControl>,
    series: bool,
    messages: Vec<Entity<Editor>>,
    /// What the composer held when the modal opened.
    draft: String,
    time: Entity<Editor>,
    start: Start,
    five_hour_reset: Option<i64>,
    cycles: u32,
    pause_minutes: u32,
    error: Option<SharedString>,
    sending: bool,
    focus_handle: FocusHandle,
}

fn message_input(text: &str, window: &mut Window, cx: &mut App) -> Entity<Editor> {
    cx.new(|cx| {
        let mut editor = Editor::auto_height(1, 6, window, cx);
        editor.set_placeholder_text("Текст сообщения", window, cx);
        editor.set_text(text, window, cx);
        editor
    })
}

impl ScheduleModal {
    fn new(
        control: WeakEntity<AutopilotControl>,
        series: bool,
        draft: String,
        five_hour_reset: Option<i64>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let first = message_input(&draft, window, cx);
        let time = cx.new(|cx| {
            let mut editor = Editor::single_line(window, cx);
            editor.set_placeholder_text("ЧЧ:ММ", window, cx);
            editor
        });
        cx.subscribe(&time, |this: &mut Self, time, event, cx| {
            if matches!(event, editor::EditorEvent::BufferEdited)
                && !time.read(cx).text(cx).is_empty()
            {
                this.start = Start::Clock;
                cx.notify();
            }
        })
        .detach();
        let focus_handle = first.focus_handle(cx);
        Self {
            control,
            series,
            messages: vec![first],
            draft,
            time,
            start: if series { Start::Soon } else { Start::Hours(1) },
            five_hour_reset,
            cycles: if series { 3 } else { 1 },
            pause_minutes: 0,
            error: None,
            sending: false,
            focus_handle,
        }
    }

    fn start_time(&self, cx: &App) -> Result<i64, &'static str> {
        let now = Local::now();
        match self.start {
            Start::Soon => Ok(now.timestamp() + SOON_SECONDS),
            Start::Hours(hours) => Ok(now.timestamp() + hours * 3600),
            Start::Cycle(cycles) => self
                .five_hour_reset
                .map(|reset| cycle_time(reset, cycles))
                .ok_or("Время сброса лимита неизвестно"),
            Start::Clock => next_clock_time(&self.time.read(cx).text(cx), now)
                .ok_or("Введите время в виде ЧЧ:ММ"),
        }
    }

    fn submit(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.sending {
            return;
        }
        let messages = self
            .messages
            .iter()
            .map(|editor| editor.read(cx).text(cx).trim().to_owned())
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>();
        let checked = if messages.is_empty() {
            Err("Напишите хотя бы одно сообщение")
        } else {
            messages
                .iter()
                .try_for_each(|message| check_message(message))
                .and_then(|()| self.start_time(cx))
        };
        let at = match checked {
            Ok(at) => at,
            Err(error) => {
                self.error = Some(error.into());
                cx.notify();
                return;
            }
        };
        let Some(control) = self.control.upgrade() else {
            cx.emit(DismissEvent);
            return;
        };
        let cycles = self.cycles;
        let pause = self.pause_minutes;
        let request = control.update(cx, |control, cx| {
            let params = schedule_params(&control.thread_id, at, &messages, cycles, pause);
            control.request("autopilot.schedule", params, cx)
        });
        self.sending = true;
        self.error = None;
        cx.notify();
        cx.spawn_in(window, async move |this, cx| {
            let result = request.await;
            this.update_in(cx, |this, window, cx| {
                this.sending = false;
                match result {
                    Ok(()) => {
                        control.update(cx, |control, cx| {
                            if !this.draft.is_empty() && messages.first() == Some(&this.draft) {
                                control.clear_composer_if(&this.draft, window, cx);
                            }
                            let message = format!("Запланировано на {}", clock(at, Local::now()));
                            show_toast(&control.workspace, message.into(), true, cx);
                        });
                        cx.emit(DismissEvent);
                    }
                    Err(error) => this.error = Some(error),
                }
                cx.notify();
            })
            .log_err();
        })
        .detach();
    }

    fn render_input(&self, editor: &Entity<Editor>, cx: &App) -> impl IntoElement {
        let settings = ThemeSettings::get_global(cx);
        let text = TextStyle {
            color: cx.theme().colors().text,
            font_family: settings.ui_font.family.clone(),
            font_fallbacks: settings.ui_font.fallbacks.clone(),
            font_size: rems(0.875).into(),
            line_height: relative(1.4),
            ..Default::default()
        };
        div()
            .w_full()
            .px_2()
            .py_1()
            .rounded_md()
            .border_1()
            .border_color(cx.theme().colors().border_variant)
            .bg(cx.theme().colors().editor_background)
            .child(EditorElement::new(
                editor,
                EditorStyle {
                    background: cx.theme().colors().editor_background,
                    local_player: cx.theme().players().local(),
                    text,
                    syntax: cx.theme().syntax().clone(),
                    ..Default::default()
                },
            ))
    }

    fn render_messages(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let removable = self.messages.len() > 1;
        v_flex()
            .id("zedlink-messages")
            .max_h(rems(18.))
            .overflow_y_scroll()
            .gap_1()
            .children(self.messages.iter().enumerate().map(|(index, editor)| {
                h_flex()
                    .gap_1()
                    .items_start()
                    .when(self.series, |row| {
                        row.child(
                            Label::new(format!("{}.", index + 1))
                                .size(LabelSize::Small)
                                .color(Color::Muted),
                        )
                    })
                    .child(self.render_input(editor, cx))
                    .when(removable, |row| {
                        row.child(
                            IconButton::new(("zedlink-remove", index), IconName::Close)
                                .icon_size(IconSize::Small)
                                .on_click(cx.listener(move |this, _, _, cx| {
                                    if this.messages.len() > 1 && index < this.messages.len() {
                                        this.messages.remove(index);
                                        cx.notify();
                                    }
                                })),
                        )
                    })
            }))
    }

    fn render_series_options(&self, cx: &mut Context<Self>) -> impl IntoElement {
        v_flex()
            .gap_2()
            .child(
                h_flex().child(
                    Button::new("zedlink-add", "Добавить сообщение")
                        .label_size(LabelSize::Small)
                        .disabled(self.messages.len() >= MAX_MESSAGES)
                        .on_click(cx.listener(|this, _, window, cx| {
                            let editor = message_input("", window, cx);
                            editor.focus_handle(cx).focus(window, cx);
                            this.messages.push(editor);
                            cx.notify();
                        })),
                ),
            )
            .child(
                h_flex()
                    .gap_2()
                    .child(Label::new("Кругов:").size(LabelSize::Small))
                    .child(
                        IconButton::new("zedlink-cycles-less", IconName::Dash)
                            .icon_size(IconSize::Small)
                            .disabled(self.cycles <= 1)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.cycles = this.cycles.saturating_sub(1).max(1);
                                cx.notify();
                            })),
                    )
                    .child(Label::new(self.cycles.to_string()).size(LabelSize::Small))
                    .child(
                        IconButton::new("zedlink-cycles-more", IconName::Plus)
                            .icon_size(IconSize::Small)
                            .disabled(self.cycles >= MAX_CYCLES)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.cycles = (this.cycles + 1).min(MAX_CYCLES);
                                cx.notify();
                            })),
                    ),
            )
            .child(
                h_flex()
                    .gap_1()
                    .flex_wrap()
                    .child(Label::new("Пауза, мин:").size(LabelSize::Small))
                    .children(PAUSE_CHOICES.map(|minutes| {
                        Button::new(("zedlink-pause", minutes as usize), minutes.to_string())
                            .label_size(LabelSize::Small)
                            .toggle_state(self.pause_minutes == minutes)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.pause_minutes = minutes;
                                cx.notify();
                            }))
                    })),
            )
    }

    fn render_start(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let now = Local::now();
        let mut choices = vec![(Start::Soon, "Скоро".to_owned())];
        choices.extend(HOUR_CHOICES.map(|hours| (Start::Hours(hours), format!("+{hours} ч"))));
        if let Some(reset) = self.five_hour_reset {
            choices.push((
                Start::Cycle(1),
                format!("После сброса, {}", clock(cycle_time(reset, 1), now)),
            ));
            choices.push((
                Start::Cycle(2),
                format!("Через 2 цикла, {}", clock(cycle_time(reset, 2), now)),
            ));
        }
        h_flex()
            .gap_1()
            .flex_wrap()
            .child(
                Label::new(if self.series {
                    "Начать:"
                } else {
                    "Когда:"
                })
                .size(LabelSize::Small),
            )
            .children(
                choices
                    .into_iter()
                    .enumerate()
                    .map(|(index, (start, label))| {
                        Button::new(("zedlink-start", index), label)
                            .label_size(LabelSize::Small)
                            .toggle_state(self.start == start)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.start = start;
                                cx.notify();
                            }))
                    }),
            )
            .child(
                Button::new("zedlink-start-clock", "В")
                    .label_size(LabelSize::Small)
                    .toggle_state(self.start == Start::Clock)
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.start = Start::Clock;
                        this.time.focus_handle(cx).focus(window, cx);
                        cx.notify();
                    })),
            )
            .child(div().w(rems(5.)).child(self.render_input(&self.time, cx)))
    }
}

impl EventEmitter<DismissEvent> for ScheduleModal {}

impl Focusable for ScheduleModal {
    fn focus_handle(&self, _cx: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl ModalView for ScheduleModal {}

impl Render for ScheduleModal {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let title = if self.series {
            "Серия по кругу"
        } else {
            "Отправить позже"
        };
        let description = if self.series {
            "Сообщения уходят по очереди: следующее после ответа на предыдущее. Потом всё сначала."
        } else {
            "Сообщение уйдёт в этот чат в выбранное время."
        };
        v_flex()
            .key_context("ZedlinkScheduleModal")
            .w(rems(36.))
            .elevation_3(cx)
            .overflow_hidden()
            .on_action(cx.listener(|_, _: &menu::Cancel, _, cx| cx.emit(DismissEvent)))
            .on_action(
                cx.listener(|this, _: &menu::SecondaryConfirm, window, cx| this.submit(window, cx)),
            )
            .child(
                Modal::new("zedlink-schedule", None)
                    .header(
                        ModalHeader::new()
                            .headline(title)
                            .description(description)
                            .show_dismiss_button(true),
                    )
                    .section(
                        Section::new().child(
                            v_flex()
                                .gap_2()
                                .child(self.render_messages(cx))
                                .when(self.series, |this| {
                                    this.child(self.render_series_options(cx))
                                })
                                .child(self.render_start(cx)),
                        ),
                    )
                    .footer(
                        ModalFooter::new()
                            .when_some(self.error.clone(), |footer, error| {
                                footer.start_slot(
                                    Label::new(error).size(LabelSize::Small).color(Color::Error),
                                )
                            })
                            .end_slot(
                                h_flex()
                                    .gap_2()
                                    .child(
                                        Button::new("zedlink-cancel", "Отмена").on_click(
                                            cx.listener(|_, _, _, cx| cx.emit(DismissEvent)),
                                        ),
                                    )
                                    .child(
                                        Button::new("zedlink-submit", "Запланировать")
                                            .style(ButtonStyle::Filled)
                                            .loading(self.sending)
                                            .disabled(self.sending)
                                            .on_click(cx.listener(|this, _, window, cx| {
                                                this.submit(window, cx)
                                            })),
                                    ),
                            ),
                    ),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> DateTime<Local> {
        Local.with_ymd_and_hms(2026, 6, 10, 12, 0, 0).unwrap()
    }

    fn job(at: i64, reason: &str, sequence: Option<Sequence>) -> Job {
        Job {
            job_id: "id".into(),
            kind: "continue".into(),
            at,
            text: "продолжай".into(),
            reason: reason.into(),
            sequence,
        }
    }

    fn status(on: bool, jobs: Vec<Job>) -> ThreadStatus {
        ThreadStatus {
            thread: ThreadFlags { auto_continue: on },
            enabled: true,
            compact_enabled: None,
            jobs,
        }
    }

    #[test]
    fn strip_stays_quiet_until_there_is_something_to_say() {
        assert_eq!(strip_text(&status(true, vec![]), now()), None);
        assert_eq!(
            strip_text(&status(false, vec![]), now()),
            Some("Автопилот выключен".into())
        );
    }

    #[test]
    fn strip_describes_a_running_series() {
        let series = Sequence {
            messages: vec!["a".into(), "b".into(), "c".into()],
            cycles: 5,
            position: 4,
        };
        let jobs = vec![job(now().timestamp() + 3600, "user", Some(series))];
        assert_eq!(
            strip_text(&status(true, jobs), now()).unwrap(),
            "Автопилот включён · серия: круг 2 из 5, сообщение 2 из 3 · следующее в 13:00"
        );
    }

    #[test]
    fn clock_input_means_the_next_such_time() {
        let today = next_clock_time("13:30", now()).unwrap();
        assert_eq!(today - now().timestamp(), 90 * 60);
        let tomorrow = next_clock_time("11:00", now()).unwrap();
        assert_eq!(tomorrow - now().timestamp(), 23 * 3600);
        assert_eq!(next_clock_time("25:00", now()), None);
        assert_eq!(next_clock_time("soon", now()), None);
    }

    #[test]
    fn one_message_once_is_not_a_series() {
        let one = vec!["a".to_owned()];
        assert_eq!(
            schedule_params("t", 1, &one, 1, 5),
            json!({"thread_id": "t", "at": 1, "text": "a"})
        );
        assert_eq!(
            schedule_params("t", 1, &one, 3, 5),
            json!({"thread_id": "t", "at": 1, "messages": ["a"], "cycles": 3, "pause_minutes": 5})
        );
        assert_eq!(
            schedule_params("t", 1, &[], 1, 0),
            json!({"thread_id": "t", "at": 1})
        );
    }

    #[test]
    fn only_compact_may_be_scheduled_as_a_command() {
        assert!(check_message("/compact").is_ok());
        assert!(check_message("/clear").is_err());
        assert!(check_message("  ").is_err());
        assert!(check_message(&"я".repeat(1501)).is_err());
    }

    #[test]
    fn the_limit_reset_belongs_to_the_agent_of_the_thread() {
        let limits = json!({"agents": [{"agent": "claude", "windows": [
            {"kind": "five_hour", "resets_at": 500}
        ]}]});
        assert_eq!(five_hour_reset(&limits, "claude-acp", 100), Some(500));
        assert_eq!(five_hour_reset(&limits, "codex-acp", 100), None);
        assert_eq!(five_hour_reset(&limits, "claude-acp", 600), None);
    }

    #[test]
    fn answers_of_old_and_new_gateways() {
        assert_eq!(parse_response(r#"{"result":{"a":1}}"#), Ok(json!({"a": 1})));
        assert_eq!(
            parse_response(r#"{"error":{"code":"UNKNOWN_JOB"}}"#),
            Err(Failure::Refused("UNKNOWN_JOB".into()))
        );
        assert_eq!(
            parse_response(r#"{"error":"INVALID_REQUEST"}"#),
            Err(Failure::Outdated)
        );
        assert_eq!(parse_response(""), Err(Failure::Outdated));
    }
}
