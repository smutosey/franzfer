//! Windows Service Control Manager adapter. One service per manifest.
use anyhow::{Context, Result, ensure};
use std::{
    ffi::OsString,
    path::PathBuf,
    sync::{
        OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;
use windows_service::{
    define_windows_service,
    service::{
        ServiceControl, ServiceControlAccept, ServiceExitCode, ServiceState, ServiceStatus,
        ServiceType,
    },
    service_control_handler::{self, ServiceControlHandlerResult, ServiceStatusHandle},
    service_dispatcher,
};

const NAME: &str = "Franzfer";
static CONFIG: OnceLock<PathBuf> = OnceLock::new();
static HANDLE: OnceLock<ServiceStatusHandle> = OnceLock::new();
static STOP: Notify = Notify::const_new();
static FAILED: AtomicBool = AtomicBool::new(false);

define_windows_service!(entry, service_main);

pub fn dispatch(config: PathBuf) -> Result<()> {
    ensure!(
        config.is_absolute(),
        "the Windows service requires an absolute --config path"
    );
    CONFIG
        .set(config)
        .map_err(|_| anyhow::anyhow!("duplicate SCM dispatch"))?;
    service_dispatcher::start(NAME, entry)?;
    ensure!(!FAILED.load(Ordering::Acquire), "Franzfer service failed");
    Ok(())
}

pub async fn stop_requested() {
    if CONFIG.get().is_some() {
        // notify_one retains a permit even if SCM Stop precedes the first poll.
        STOP.notified().await;
    } else {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn status(state: ServiceState, failed: bool) -> ServiceStatus {
    let pending = matches!(
        state,
        ServiceState::StartPending | ServiceState::StopPending
    );
    ServiceStatus {
        service_type: ServiceType::OWN_PROCESS,
        current_state: state,
        controls_accepted: if state == ServiceState::Running {
            ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN
        } else {
            ServiceControlAccept::empty()
        },
        exit_code: if failed {
            ServiceExitCode::ServiceSpecific(1)
        } else {
            ServiceExitCode::NO_ERROR
        },
        checkpoint: u32::from(pending),
        wait_hint: if pending {
            Duration::from_secs(60)
        } else {
            Duration::ZERO
        },
        process_id: None,
    }
}

pub fn ready() {
    if let Some(h) = HANDLE.get()
        && h.set_service_status(status(ServiceState::Running, false))
            .is_err()
    {
        FAILED.store(true, Ordering::Release);
        STOP.notify_one();
    }
}

fn on_control(event: ServiceControl) -> ServiceControlHandlerResult {
    use ServiceControlHandlerResult::{NoError, NotImplemented};
    match event {
        ServiceControl::Stop | ServiceControl::Shutdown => {
            if let Some(h) = HANDLE.get() {
                let _ = h.set_service_status(status(ServiceState::StopPending, false));
            }
            STOP.notify_one();
            NoError
        }
        ServiceControl::Interrogate => NoError,
        _ => NotImplemented,
    }
}

fn run() -> Result<()> {
    let handle = service_control_handler::register(NAME, on_control)?;
    HANDLE
        .set(handle)
        .map_err(|_| anyhow::anyhow!("SCM already registered"))?;
    handle.set_service_status(status(ServiceState::StartPending, false))?;
    let config = CONFIG
        .get()
        .context("missing service configuration")?
        .clone();
    for instance in crate::settings::load(&config)? {
        let route = instance.config;
        ensure!(
            route.ca.is_absolute()
                && route.certificate.is_absolute()
                && route.private_key.is_absolute()
                && route.store.as_ref().is_none_or(|s| s.ca.is_absolute()),
            "service certificate paths must be absolute"
        );
    }
    // SCM owns the callback stack. Run the application on a stack with
    // sufficient headroom for nested S3 futures, even in debug builds.
    const STACK: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .name("franzfer-service".into())
        .stack_size(STACK)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(STACK)
                .enable_all()
                .build()?
                .block_on(crate::execute(crate::Args {
                    config,
                    instance: None,
                    command: crate::Action::Run { once: false },
                }))
        })?
        .join()
        .map_err(|_| anyhow::anyhow!("service worker panicked"))?
}

fn service_main(_: Vec<OsString>) {
    // Do not unwind across the SCM callback boundary. The terminal state is
    // reported exactly once, after execute() has dropped journal and locks.
    if !matches!(std::panic::catch_unwind(run), Ok(Ok(()))) {
        FAILED.store(true, Ordering::Release);
    }
    if let Some(h) = HANDLE.get() {
        let _ = h.set_service_status(status(
            ServiceState::Stopped,
            FAILED.load(Ordering::Acquire),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scm_state_contract() {
        for pending in [ServiceState::StartPending, ServiceState::StopPending] {
            let s = status(pending, false);
            assert!(s.checkpoint > 0 && !s.wait_hint.is_zero() && s.controls_accepted.is_empty());
        }
        let running = status(ServiceState::Running, false);
        assert!(
            running
                .controls_accepted
                .contains(ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN)
        );
        assert_eq!(running.checkpoint, 0);
        let stopped = status(ServiceState::Stopped, true);
        assert!(stopped.controls_accepted.is_empty());
        assert!(matches!(
            stopped.exit_code,
            ServiceExitCode::ServiceSpecific(1)
        ));
    }
    #[test]
    fn reject_relative_config_before_connecting_to_scm() {
        assert!(dispatch("franzfer.toml".into()).is_err());
    }
}

/// Use the actual journal owner's token. Environment variables are mutable
/// and service accounts may have no interactive user name.
pub(crate) fn process_actor() -> std::io::Result<String> {
    use std::{
        ffi::CStr,
        io,
        os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
        ptr,
    };
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::{
            Authorization::ConvertSidToStringSidA, GetTokenInformation, SECURITY_MAX_SID_SIZE,
            TOKEN_QUERY, TOKEN_USER, TokenUser,
        },
        System::Threading::{GetCurrentProcess, OpenProcessToken},
    };

    #[repr(C)]
    struct UserBuffer {
        user: TOKEN_USER,
        storage: [u8; SECURITY_MAX_SID_SIZE as usize],
    }
    let mut buffer = std::mem::MaybeUninit::<UserBuffer>::uninit();
    let mut token = ptr::null_mut();
    let mut size = 0;
    let mut text = ptr::null_mut();
    // SAFETY: take ownership only after OpenProcessToken succeeds. TokenUser
    // writes an aligned TOKEN_USER and its SID into the same live buffer.
    // Read only the initialized SID field after success. Windows allocates
    // the NUL-terminated ASCII string and requires LocalFree after copying.
    unsafe {
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = OwnedHandle::from_raw_handle(token);
        if GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buffer.as_mut_ptr().cast(),
            size_of::<UserBuffer>() as u32,
            &mut size,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        if ConvertSidToStringSidA((*buffer.as_ptr()).user.User.Sid, &mut text) == 0 {
            return Err(io::Error::last_os_error());
        }
        let id = CStr::from_ptr(text.cast()).to_string_lossy().into_owned();
        LocalFree(text.cast());
        Ok(format!("sid:{id}"))
    }
}

#[test]
fn r6_02_audit_account_matches_windows_identity() -> Result<()> {
    let output = std::process::Command::new("powershell.exe")
        .args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "[System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value",
        ])
        .env("USERNAME", "untrusted-test-value")
        .output()?;
    assert!(output.status.success());
    assert_eq!(
        process_actor()?,
        format!("sid:{}", String::from_utf8(output.stdout)?.trim())
    );
    Ok(())
}
