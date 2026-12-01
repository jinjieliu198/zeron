use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use zeron_rpc::{RpcError, RpcReply, RpcService, methods};

use crate::{Engine, EngineConfig, InstanceLock, WorkspaceScope, deferred, desktop_notify};

pub use zeron_launch::{
    APP_ENV, ENGINE_EXECUTABLES, ENGINE_SUBCOMMAND, MANAGED_ENV, app_path, engine_command,
    reap, spawn_detached,
};

const HANDOFF: Duration = Duration::from_secs(60);

pub fn launch(config: &EngineConfig, app_exe: &Path) -> std::io::Result<Child> {
    zeron_launch::launch(
        &zeron_launch::LaunchConfig {
            data_dir: config.data_dir.clone(),
            ipc_port: config.ipc_port,
            edge_url: config.edge_url.clone(),
            workos_client_id: config.workos_client_id.clone(),
            edge_token: config.edge_token.clone(),
            org_id: config.org_id.clone(),
        },
        app_exe,
    )
}

struct ManagedRpc {
    inner: Arc<dyn RpcService>,
    stop_tx: tokio::sync::mpsc::UnboundedSender<()>,
    data_dir: PathBuf,
    runtime: Arc<tokio::sync::Mutex<Option<crate::EngineRuntime>>>,
    quit: crate::keep_running::QuitWhenIdle,
}

impl ManagedRpc {
    async fn sessions(&self) -> Option<crate::sessions::SessionsEngine> {
        self.runtime
            .lock()
            .await
            .as_ref()
            .map(|runtime| runtime.core().sessions.clone())
    }

    async fn doc_host(&self) -> Option<crate::doc_host::DocHost> {
        self.runtime
            .lock()
            .await
            .as_ref()
            .map(|runtime| runtime.core().doc_host.clone())
    }
}

#[async_trait]
impl RpcService for ManagedRpc {
    async fn handle(&self, method: &str, params: serde_json::Value) -> Result<RpcReply, RpcError> {
        use crate::keep_running as keep;
        if zeron_rpc::caller().is_local()
            && !matches!(method, methods::APP_QUITTING | methods::QUIT_CHECK)
            && self.quit.disarm()
        {
            tracing::info!(method, "the app is back: the engine keeps running");
        }
        match method {
            methods::STOP_ENGINE => {
                let stop_tx = self.stop_tx.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let _ = stop_tx.send(());
                });
                RpcReply::value(&serde_json::json!({ "ok": true }))
            }
            methods::GET_BACKGROUND_SETTINGS => RpcReply::value(&keep::load(&self.data_dir)),
            methods::SET_BACKGROUND_SETTINGS => {
                let settings: keep::BackgroundSettings = serde_json::from_value(params)
                    .map_err(|err| RpcError::BadParams(err.to_string()))?;
                keep::save(&self.data_dir, &settings)
                    .map_err(|err| RpcError::Failed(format!("couldn't save: {err}")))?;
                RpcReply::value(&settings)
            }
            methods::QUIT_CHECK => {
                let working = match self.sessions().await {
                    Some(sessions) => sessions.chats_with_work().len(),
                    None => 0,
                };
                RpcReply::value(&keep::QuitCheck {
                    keep_running: keep::load(&self.data_dir).keep_running_after_quit,
                    working,
                })
            }
            methods::APP_QUITTING => {
                let stop_work = params
                    .get("stopWork")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false);
                let mut stopped = 0;
                if stop_work
                    && let (Some(sessions), Some(doc_host)) = (self.sessions().await, self.doc_host().await)
                {
                    for chat in sessions.chats_with_work() {
                        match doc_host.queue_command(
                            &chat,
                            zeron_doc::SessionCommandPayload::Interrupt {},
                        ) {
                            Ok(_) => stopped += 1,
                            Err(err) => tracing::warn!(chat, error = %err, "couldn't stop a chat as the app quit"),
                        }
                    }
                }
                if let Some(sessions) = self.sessions().await {
                    tokio::spawn(async move { sessions.warm_stop_all().await });
                }
                tracing::info!(stop_work, stopped, "the app quit: stopping once nothing is pending");
                self.quit.arm();
                RpcReply::value(&serde_json::json!({ "ok": true, "stopped": stopped }))
            }
            _ => self.inner.handle(method, params).await,
        }
    }
}

async fn stop_after_quit(
    runtime: Arc<tokio::sync::Mutex<Option<crate::EngineRuntime>>>,
    quit: crate::keep_running::QuitWhenIdle,
) {
    let sessions = loop {
        if let Some(runtime) = runtime.lock().await.as_ref() {
            break Some(runtime.core().sessions.clone());
        }
        if quit.armed() {
            break None;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    crate::keep_running::wait_until_idle_after_quit(quit, move || {
        sessions
            .as_ref()
            .map_or(0, crate::keep_running::pending)
    })
    .await;
}

async fn acquire_lock(data_dir: &Path) -> anyhow::Result<InstanceLock> {
    let deadline = std::time::Instant::now() + HANDOFF;
    loop {
        match InstanceLock::acquire(data_dir) {
            Ok(lock) => return Ok(lock),
            Err(err) if std::time::Instant::now() >= deadline => return Err(err.into()),
            Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
}

fn installed_executable(exe: &Path, install: &zeron_update::InstallKind) -> PathBuf {
    let name = exe.file_name().unwrap_or_default();
    match install {
        zeron_update::InstallKind::Managed { app_root } => app_root.join("current").join(name),
        zeron_update::InstallKind::MacApp { bundle } => {
            bundle.join("Contents").join("MacOS").join(name)
        }
        #[cfg(windows)]
        zeron_update::InstallKind::WindowsPortable { directory } => directory.join("zeron.exe"),
        _ => exe.to_path_buf(),
    }
}

pub(crate) fn mcp_executable() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    let raw = exe.to_string_lossy();
    let deleted = raw.ends_with(" (deleted)");
    let exe = match raw.strip_suffix(" (deleted)") {
        Some(path) => PathBuf::from(path),
        None => exe.clone(),
    };
    if !deleted && exe.exists() {
        return Some(exe);
    }
    let installed = installed_executable(&exe, &zeron_update::detect_install());
    tracing::info!(stale = %exe.display(), installed = %installed.display(), "this engine's image moved; agents launch the installed Zeron MCP");
    installed.exists().then_some(installed)
}

fn stop_when_uninstalled(
    runtime: &crate::EngineRuntime,
    stop: tokio::sync::mpsc::UnboundedSender<()>,
) {
    const CHECK: Duration = Duration::from_secs(30);
    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    let install = zeron_update::detect_install();
    let installed = installed_executable(&exe, &install);
    let sessions = runtime.core().sessions.clone();
    let terminals = runtime.core().terminals.clone();
    let updater = runtime.core().updater();
    let root = install_root(&install, &installed);
    tokio::spawn(async move {
        let (tx, mut changed) = tokio::sync::mpsc::unbounded_channel::<()>();
        let _keep = tx.clone();
        let watched = match root.clone() {
            Some(root) => tokio::task::spawn_blocking(move || {
                let hub = crate::fs_watch::FsWatchHub::global();
                let mut watches = Vec::new();
                for dir in std::iter::once(root.as_path()).chain(root.parent()) {
                    let tx = tx.clone();
                    watches.push(
                        hub.watch(dir, notify::RecursiveMode::NonRecursive, move |_| {
                            let _ = tx.send(());
                        }),
                    );
                }
                watches
            })
            .await
            .unwrap_or_default(),
            None => Vec::new(),
        };
        let live = || !watched.is_empty() && watched.iter().all(crate::fs_watch::FsWatch::is_live);
        let mut told_updater = false;
        loop {
            if installed.exists() || sessions.any_active() || terminals.any_open() {
                if !told_updater && live() {
                    told_updater = true;
                    if let Some(updater) = &updater {
                        updater.follow_installs();
                    }
                }
                let gone = !installed.exists();
                if gone || !live() {
                    tokio::select! {
                        () = tokio::time::sleep_until(zeron_sync::wake::next_beat(CHECK)) => {}
                        event = changed.recv() => if event.is_none() { return },
                    }
                } else if changed.recv().await.is_none() {
                    return;
                }
                while let Ok(Some(())) =
                    tokio::time::timeout(Duration::from_millis(500), changed.recv()).await
                {
                }
                if let Some(updater) = &updater {
                    updater.poke();
                }
                continue;
            }
            tracing::info!(path = %installed.display(), "the app is gone; stopping the background engine");
            let _ = stop.send(());
            return;
        }
    });
}

fn install_root(install: &zeron_update::InstallKind, installed: &Path) -> Option<PathBuf> {
    match install {
        zeron_update::InstallKind::Managed { app_root } => Some(app_root.clone()),
        zeron_update::InstallKind::MacApp { bundle } => Some(bundle.clone()),
        _ => installed.parent().map(Path::to_path_buf),
    }
}

#[cfg(target_os = "macos")]
fn app_starts_engine() -> bool {
    let Some(bundle) = std::env::var_os(APP_ENV).map(PathBuf::from) else {
        return false;
    };
    app_running(&bundle.join("Contents").join("MacOS"))
}

#[cfg(target_os = "macos")]
fn app_running(dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt as _;
    let dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let mut pids = vec![0 as libc::pid_t; 8192];
    let bytes = (pids.len() * std::mem::size_of::<libc::pid_t>()) as libc::c_int;
    let count = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), bytes) };
    let mut path = vec![0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    for &pid in pids.iter().take(count.max(0) as usize) {
        if pid <= 0 {
            continue;
        }
        let len = unsafe { libc::proc_pidpath(pid, path.as_mut_ptr().cast(), path.len() as u32) };
        if len <= 0 {
            continue;
        }
        let exe = Path::new(std::ffi::OsStr::from_bytes(&path[..len as usize]));
        let is_engine = exe
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| ENGINE_EXECUTABLES.contains(&name));
        if exe.parent() == Some(dir.as_path()) && !is_engine {
            return true;
        }
    }
    false
}

fn relaunch_self() -> anyhow::Result<()> {
    let exe = installed_executable(&std::env::current_exe()?, &zeron_update::detect_install());
    let mut command = Command::new(exe);
    command.args(std::env::args_os().skip(1));
    let child = spawn_detached(&mut command)?;
    reap(child);
    Ok(())
}

impl Engine {
    pub async fn run_managed(self) -> anyhow::Result<()> {
        let config = self.config;
        tracing::info!(data_dir = %config.data_dir.display(), port = config.ipc_port, "background engine starting");
        std::fs::create_dir_all(&config.data_dir)?;
        crate::update_trial::boot(&config.data_dir)?;
        let lock = acquire_lock(&config.data_dir).await?;
        desktop_notify::enable();
        crate::sessions::expect_ipc_port(true);

        let mut engine = deferred::DeferredEngine::prepare(&config).await?;
        let (stop_tx, mut stop_rx) = tokio::sync::mpsc::unbounded_channel();
        let quit = crate::keep_running::QuitWhenIdle::default();
        let service: Arc<dyn RpcService> = Arc::new(ManagedRpc {
            inner: engine.service.clone(),
            stop_tx: stop_tx.clone(),
            data_dir: config.data_dir.clone(),
            runtime: engine.runtime.clone(),
            quit: quit.clone(),
        });
        let server = {
            let deadline = std::time::Instant::now() + HANDOFF;
            loop {
                match crate::serve_ipc(config.ipc_port, &config.data_dir, service.clone()).await {
                    Ok(server) => break server,
                    Err(err) if std::time::Instant::now() >= deadline => return Err(err.into()),
                    Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
                }
            }
        };

        let restart_stop = stop_tx.clone();
        let stopped_for_update = Arc::new(std::sync::atomic::AtomicBool::new(false));
        #[cfg(target_os = "macos")]
        zeron_update::set_managed_restart_ready(app_starts_engine);
        zeron_update::set_managed_restart(managed_restart(
            config.data_dir.clone(),
            || std::env::current_exe().ok(),
            restart_stop,
            stopped_for_update.clone(),
        ));
        let uninstalled_stop = stop_tx.clone();
        if !engine.profile_is_resolved {
            crate::update_trial::commit_without_a_profile(&config);
        }
        let trial_config = config.clone();
        let boot = engine.spawn_boot(
            config.clone(),
            lock,
            Some(config.ipc_port),
            move |runtime| {
                if let Some(updater) = runtime.core().updater() {
                    updater.restart_when_superseded();
                }
                stop_when_uninstalled(runtime, uninstalled_stop);
                crate::update_trial::prove_and_commit(runtime.core(), &trial_config);
            },
        );

        let mut auth_state = engine.auth.watch_state();
        let mut assembly = engine.state();
        let synced = engine.workspace_scope == WorkspaceScope::Synced;
        let mut stop_requested = false;
        let outcome = tokio::select! {
            result = crate::shutdown_signal() => result.map_err(anyhow::Error::from),
            _ = stop_rx.recv() => {
                tracing::info!("background engine stop requested");
                stop_requested = true;
                Ok(())
            }
            () = stop_after_quit(engine.runtime.clone(), quit.clone()) => {
                tracing::info!("the app quit and nothing is pending: stopping");
                Ok(())
            }
            _ = crate::wait_for_signed_out(&mut auth_state), if synced => {
                tracing::info!("signed out; stopping the synced background engine");
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(())
            }
            failure = async {
                match deferred::wait(&mut assembly).await {
                    Ok(()) => std::future::pending().await,
                    Err(message) => message,
                }
            } => Err(anyhow::anyhow!("engine assembly failed: {failure}")),
        };
        tracing::info!("background engine shutting down");
        server.abort();
        boot.abort();
        engine.refresh_task.abort();
        engine.auth.quiesce_refresh(Duration::from_secs(10)).await;
        let runtime = engine.runtime.lock().await.take();
        if let Some(runtime) = runtime {
            runtime.shutdown().await;
        }
        #[cfg(target_os = "macos")]
        {
            let booted = if stop_requested {
                crate::update_trial::boot(&config.data_dir)
            } else {
                Ok(())
            };
            let for_update = stopped_for_update.load(std::sync::atomic::Ordering::SeqCst);
            if comes_back(for_update, stop_requested) {
                if let Err(err) = &booted {
                    tracing::error!(error = %format!("{err:#}"), "the update couldn't start");
                }
                match after_a_failed_update(&config.data_dir) {
                    AfterFailedUpdate::Exec => return Err(exec_installed().into()),
                    AfterFailedUpdate::LeaveIt => {
                        tracing::info!("another engine has the update in hand; leaving it");
                        return outcome;
                    }
                }
            }
            booted?;
        }
        #[cfg(not(target_os = "macos"))]
        let _ = stop_requested;
        outcome
    }
}

fn managed_restart(
    data_dir: PathBuf,
    exe: impl Fn() -> Option<PathBuf> + Send + Sync + 'static,
    stop: tokio::sync::mpsc::UnboundedSender<()>,
    stopped_for_update: Arc<std::sync::atomic::AtomicBool>,
) -> impl Fn() -> anyhow::Result<()> + Send + Sync + 'static {
    use zeron_update::transaction;
    move || {
        if cfg!(target_os = "macos") {
            if transaction::read(&data_dir).is_some_and(|update| update.in_progress()) {
                let exe = exe();
                let here = |step: fn(&Path, &Path) -> bool| {
                    exe.as_deref().is_some_and(|exe| step(&data_dir, exe))
                };
                if here(transaction::superseded_from) {
                    tracing::info!("restarting into a newer app: the app starts the new engine");
                } else {
                    stop_for_update(here(transaction::starts_from))?;
                    stopped_for_update.store(true, std::sync::atomic::Ordering::SeqCst);
                    tracing::info!("restarting into the update: this engine becomes the new one");
                }
            } else {
                tracing::info!("restarting into the update: the app starts the new engine");
            }
        } else {
            relaunch_self()?;
        }
        let _ = stop.send(());
        Ok(())
    }
}

#[cfg(target_os = "macos")]
fn comes_back(stopped_for_update: bool, stop_requested: bool) -> bool {
    stopped_for_update && stop_requested
}

fn stop_for_update(starts_here: bool) -> anyhow::Result<()> {
    anyhow::ensure!(
        starts_here,
        "this engine can't start the new version itself, so it kept running the current one"
    );
    Ok(())
}

#[cfg(target_os = "macos")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterFailedUpdate {
    Exec,
    LeaveIt,
}

#[cfg(target_os = "macos")]
fn after_a_failed_update(data_dir: &Path) -> AfterFailedUpdate {
    use zeron_update::transaction::{self, Phase};
    let lock = match InstanceLock::acquire(data_dir) {
        Ok(lock) => lock,
        Err(_) if stamped_by_this_process(data_dir) => {
            tracing::warn!("this engine still holds its own data-directory lock; coming back");
            return AfterFailedUpdate::Exec;
        }
        Err(_) => return AfterFailedUpdate::LeaveIt,
    };
    let after = match transaction::read(data_dir) {
        None => AfterFailedUpdate::Exec,
        Some(update) if !update.in_progress() => AfterFailedUpdate::Exec,
        Some(update) if update.phase == Phase::Requested => {
            transaction::fail_request(
                data_dir,
                &update.id,
                "Zeron couldn't start the new version, so it stayed on this one.".into(),
            );
            let failed = transaction::read(data_dir)
                .is_some_and(|now| now.id == update.id && now.phase == Phase::Failed);
            if failed { AfterFailedUpdate::Exec } else { AfterFailedUpdate::LeaveIt }
        }
        Some(_) => AfterFailedUpdate::LeaveIt,
    };
    if after == AfterFailedUpdate::Exec {
        tracing::error!("the update didn't start; coming back on the installed version");
    }
    drop(lock);
    after
}

#[cfg(target_os = "macos")]
fn stamped_by_this_process(data_dir: &Path) -> bool {
    std::fs::read_to_string(data_dir.join("engine.lock"))
        .is_ok_and(|holder| holder.trim() == std::process::id().to_string())
}

#[cfg(target_os = "macos")]
fn exec_installed() -> std::io::Error {
    use std::os::unix::process::CommandExt as _;
    let exe = match std::env::current_exe() {
        Ok(exe) => installed_executable(&exe, &zeron_update::detect_install()),
        Err(err) => return err,
    };
    Command::new(exe).args(std::env::args_os().skip(1)).exec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relaunches_run_the_installed_version() {
        let exe = Path::new("/home/me/.zeron/app/0.2.114/zeron-engine");
        assert_eq!(
            installed_executable(
                exe,
                &zeron_update::InstallKind::Managed {
                    app_root: PathBuf::from("/home/me/.zeron/app"),
                }
            ),
            PathBuf::from("/home/me/.zeron/app/current/zeron-engine")
        );
        assert_eq!(
            installed_executable(
                Path::new("/Applications/Zeron.app/Contents/MacOS/Zeron Engine"),
                &zeron_update::InstallKind::MacApp {
                    bundle: PathBuf::from("/Applications/Zeron.app"),
                }
            ),
            PathBuf::from("/Applications/Zeron.app/Contents/MacOS/Zeron Engine")
        );
        assert_eq!(
            installed_executable(exe, &zeron_update::InstallKind::Unmanaged),
            exe.to_path_buf()
        );
    }

    #[cfg(target_os = "macos")]
    struct MacInstall {
        _root: tempfile::TempDir,
        data: PathBuf,
        bundle: PathBuf,
        engine: PathBuf,
    }

    #[cfg(target_os = "macos")]
    impl MacInstall {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let base = std::fs::canonicalize(root.path()).unwrap();
            let bundle = base.join("Applications/Zeron.app");
            let engine = bundle.join("Contents/MacOS/Zeron Engine");
            std::fs::create_dir_all(engine.parent().unwrap()).unwrap();
            std::fs::write(&engine, "").unwrap();
            std::fs::write(
                bundle.join("Contents/Info.plist"),
                "<plist><key>ZeronVersion</key><string>1.0.0</string></plist>",
            )
            .unwrap();
            let data = base.join(".zeron");
            std::fs::create_dir_all(&data).unwrap();
            Self { _root: root, data, bundle, engine }
        }

        fn request_update(&self) {
            let incoming = self.bundle.with_file_name(".Zeron.app.new-next");
            std::fs::create_dir_all(incoming.join("Contents/MacOS")).unwrap();
            zeron_update::transaction::request(
                &self.data,
                zeron_update::transaction::Layout::MacBundle {
                    bundle: self.bundle.clone(),
                    incoming,
                },
                "1.0.0",
                "2.0.0",
                zeron_update::transaction::RestartMode::Relaunch,
            )
            .unwrap();
        }

        fn restart_from(&self, exe: &Path) -> (bool, bool, bool) {
            let (stop, mut stopped) = tokio::sync::mpsc::unbounded_channel();
            let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let exe = exe.to_path_buf();
            let restart =
                managed_restart(self.data.clone(), move || Some(exe.clone()), stop, flag.clone());
            let went_ahead = restart().is_ok();
            (
                went_ahead,
                stopped.try_recv().is_ok(),
                flag.load(std::sync::atomic::Ordering::SeqCst),
            )
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_newer_app_installed_by_the_app_still_stops_the_engine() {
        let install = MacInstall::new();
        let elsewhere = install.data.join("not-the-installation/Zeron Engine");
        for exe in [&install.engine, &elsewhere] {
            assert_eq!(install.restart_from(exe), (true, true, false), "{}", exe.display());
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn an_update_this_engine_carries_out_stops_it_flagged() {
        let install = MacInstall::new();
        install.request_update();
        let earlier = install.bundle.with_file_name(".Zeron.app.new-earlier");
        for exe in [install.engine.clone(), earlier.join("Contents/MacOS/Zeron Engine")] {
            assert_eq!(install.restart_from(&exe), (true, true, true), "{}", exe.display());
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn an_update_this_engine_cant_start_never_stops_it() {
        let install = MacInstall::new();
        install.request_update();
        let beside = install.data.join("build/Zeron Engine");
        assert_eq!(install.restart_from(&beside), (false, false, false));
        let refused = stop_for_update(false).unwrap_err().to_string();
        assert!(refused.contains("kept running"), "{refused}");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_backstop_leaves_another_engines_update_alone() {
        use zeron_update::transaction::{self, Phase};
        let install = MacInstall::new();
        install.request_update();
        let other = InstanceLock::acquire(&install.data).unwrap();
        std::fs::write(install.data.join("engine.lock"), "999999").unwrap();
        assert_eq!(after_a_failed_update(&install.data), AfterFailedUpdate::LeaveIt);
        assert_eq!(transaction::read(&install.data).unwrap().phase, Phase::Requested);
        drop(other);
        assert_eq!(after_a_failed_update(&install.data), AfterFailedUpdate::Exec);
        assert_eq!(transaction::read(&install.data).unwrap().phase, Phase::Failed);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_leaked_lock_of_its_own_still_comes_back() {
        use zeron_update::transaction::{self, Phase};
        let install = MacInstall::new();
        install.request_update();
        let leaked = InstanceLock::acquire(&install.data).unwrap();
        assert_eq!(after_a_failed_update(&install.data), AfterFailedUpdate::Exec);
        assert_eq!(transaction::read(&install.data).unwrap().phase, Phase::Requested);
        drop(leaked);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn another_process_trial_is_left_alone() {
        use zeron_update::transaction::{self, Phase};
        let install = MacInstall::new();
        install.request_update();
        for phase in [Phase::Trial, Phase::Restoring] {
            let mut record = transaction::read(&install.data).unwrap();
            record.phase = phase;
            record.trial_pid = Some(1);
            std::fs::write(
                install.data.join("update-transaction.json"),
                serde_json::to_vec(&record).unwrap(),
            )
            .unwrap();
            assert_eq!(after_a_failed_update(&install.data), AfterFailedUpdate::LeaveIt);
            assert_eq!(transaction::read(&install.data).unwrap().phase, phase);
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_newer_app_installed_during_an_update_still_stops_the_engine() {
        let install = MacInstall::new();
        install.request_update();
        std::fs::write(
            install.bundle.join("Contents/Info.plist"),
            "<plist><key>ZeronVersion</key><string>3.0.0</string></plist>",
        )
        .unwrap();
        assert_eq!(install.restart_from(&install.engine), (true, true, false));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn only_the_updates_own_stop_brings_it_back() {
        assert!(comes_back(true, true));
        assert!(!comes_back(true, false), "SIGTERM or sign-out won");
        assert!(!comes_back(false, true), "StopEngine, or the app's own update");
        assert!(!comes_back(false, false));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_running_app_is_found_in_its_bundle() {
        let dir = tempfile::tempdir().unwrap();
        let macos = dir.path().join("Bundle").join("Contents").join("MacOS");
        std::fs::create_dir_all(&macos).unwrap();
        let source = dir.path().join("wait.c");
        std::fs::write(
            &source,
            "#include <unistd.h>\nint main(void){sleep(30);return 0;}\n",
        )
        .unwrap();
        let built = dir.path().join("wait");
        let compiled = std::process::Command::new("cc")
            .arg("-o")
            .arg(&built)
            .arg(&source)
            .status();
        if !compiled.is_ok_and(|status| status.success()) {
            eprintln!("no C compiler: skipping");
            return;
        }
        let start = |name: &str| {
            let exe = macos.join(name);
            std::fs::copy(&built, &exe).unwrap();
            std::process::Command::new(&exe).spawn().unwrap()
        };
        assert!(!app_running(&macos), "nothing runs from the bundle yet");
        let mut engine = start("Zeron Engine");
        std::thread::sleep(Duration::from_millis(200));
        assert!(!app_running(&macos), "the engine isn't the app");
        let mut app = start("zeron");
        std::thread::sleep(Duration::from_millis(200));
        assert!(app_running(&macos));
        for child in [&mut engine, &mut app] {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
