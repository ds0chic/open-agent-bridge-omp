//! Invalidation events for the stdio bridge. The directory is watched instead
//! of the sidecar inode: most hosts publish by replacing the file. An event
//! carries no identity or session data. Only the normal owner-checked resolver
//! can authorize a new binding, and it runs *after* the next watch is armed.

use crate::HostContext;
use oab_sys::proc_tree::{session_runtime_dir, state_dir};
use std::io;
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub struct BindingEvents {
    directory: PathBuf,
    file: Option<PathBuf>,
}

impl BindingEvents {
    pub fn for_host(harness: &str, ctx: &HostContext) -> Option<Self> {
        match harness {
            "claude" => Some(Self::file(
                crate::claude::claude_config_dir(&ctx.env)
                    .join("sessions")
                    .join(format!("{}.json", ctx.host_pid)),
            )),
            "codex" => Some(Self::file(crate::codex::codex_binding_path(
                ctx.env.get("AGENT_BRIDGE_CODEX_WS_URL")?,
                &state_dir(),
            ))),
            "opencode" => Some(Self::file(
                session_runtime_dir()
                    .join("events")
                    .join(format!("opencode-{}", ctx.host_pid))
                    .join("notify"),
            )),
            "antigravity" => Some(Self {
                directory: session_runtime_dir(),
                file: None,
            }),
            // Grok's immutable session is bound via the environment.
            _ => None,
        }
    }

    fn file(path: PathBuf) -> Self {
        Self {
            directory: path.parent().unwrap_or(Path::new(".")).to_owned(),
            file: Some(path),
        }
    }

    pub fn arm(
        &self,
    ) -> io::Result<impl std::future::Future<Output = io::Result<()>> + Send + 'static> {
        // The directory may not exist yet when a wrapper launches the bridge.
        // Watching its nearest ancestor also catches first publication.
        let parent = self
            .directory
            .ancestors()
            .find(|p| p.is_dir())
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        platform::arm(parent, self.file.as_deref())
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod platform {
    use super::*;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use tokio::io::unix::AsyncFd;

    fn owned(raw: libc::c_int) -> io::Result<OwnedFd> {
        if raw == -1 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: only new, uniquely owned inotify/kqueue descriptors reach here.
        Ok(unsafe { OwnedFd::from_raw_fd(raw) })
    }

    #[cfg(target_os = "linux")]
    pub fn arm(
        dir: &Path,
        _: Option<&Path>,
    ) -> io::Result<impl std::future::Future<Output = io::Result<()>>> {
        use std::os::unix::ffi::OsStrExt;
        let name = std::ffi::CString::new(dir.as_os_str().as_bytes())?;
        // SAFETY: both syscalls return owned descriptors or -1; the path is
        // a valid C string for the duration of inotify_add_watch.
        let fd = owned(unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) })?;
        let mask = libc::IN_CREATE
            | libc::IN_MOVED_TO
            | libc::IN_MOVED_FROM
            | libc::IN_DELETE
            | libc::IN_DELETE_SELF
            | libc::IN_MOVE_SELF
            | libc::IN_CLOSE_WRITE;
        if unsafe { libc::inotify_add_watch(fd.as_raw_fd(), name.as_ptr(), mask) } == -1 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the exclusive OwnedFd is moved into AsyncFd and never
        // replaced, borrowed mutably, or closed before deregistration.
        let fd = unsafe { AsyncFd::register_with_interest(fd, tokio::io::Interest::READABLE) }?;
        Ok(async move {
            // This is a one-shot invalidation, not an event journal. Dropping
            // the descriptor retires the watch and its entire pending burst.
            let _ready = fd.readable().await?;
            Ok(())
        })
    }

    #[cfg(target_os = "macos")]
    pub fn arm(
        dir: &Path,
        file: Option<&Path>,
    ) -> io::Result<impl std::future::Future<Output = io::Result<()>>> {
        use std::os::unix::fs::OpenOptionsExt;
        // SAFETY: kqueue returns a new descriptor; all registered files stay
        // alive for the whole wait. No user data is passed back from kevent.
        let fd = owned(unsafe { libc::kqueue() })?;
        let raw = fd.as_raw_fd();
        if unsafe { libc::fcntl(raw, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
            return Err(io::Error::last_os_error());
        }
        let mut files = Vec::new();
        for path in std::iter::once(dir).chain(file) {
            let watched = match std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_EVTONLY)
                .open(path)
            {
                Ok(file) => file,
                Err(e) if path != dir && e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let ev = libc::kevent {
                ident: watched.as_raw_fd() as usize,
                filter: libc::EVFILT_VNODE,
                flags: libc::EV_ADD | libc::EV_ONESHOT,
                fflags: libc::NOTE_WRITE
                    | libc::NOTE_DELETE
                    | libc::NOTE_RENAME
                    | libc::NOTE_REVOKE,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            if unsafe { libc::kevent(raw, &ev, 1, std::ptr::null_mut(), 0, std::ptr::null()) } == -1
            {
                return Err(io::Error::last_os_error());
            }
            files.push(watched);
        }
        // SAFETY: the exclusive OwnedFd is moved into AsyncFd and never
        // replaced, borrowed mutably, or closed before deregistration.
        let fd = unsafe { AsyncFd::register_with_interest(fd, tokio::io::Interest::READABLE) }?;
        Ok(async move {
            let _files = files;
            let _ready = fd.readable().await?;
            Ok(())
        })
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::sync::Arc;
    use windows_sys::Win32::Foundation::{INVALID_HANDLE_VALUE, WAIT_OBJECT_0};
    use windows_sys::Win32::Storage::FileSystem::{
        FindCloseChangeNotification, FindFirstChangeNotificationW, FILE_NOTIFY_CHANGE_DIR_NAME,
        FILE_NOTIFY_CHANGE_FILE_NAME, FILE_NOTIFY_CHANGE_LAST_WRITE,
    };
    use windows_sys::Win32::System::Threading::{
        CreateEventW, SetEvent, WaitForMultipleObjects, INFINITE,
    };

    // FindCloseChangeNotification, not CloseHandle, owns a directory watch.
    struct Change(usize);
    impl Drop for Change {
        fn drop(&mut self) {
            // SAFETY: the handle was created below and is closed once, after the wait.
            unsafe {
                FindCloseChangeNotification(self.0 as _);
            }
        }
    }

    struct Cancel(Arc<OwnedHandle>);
    impl Drop for Cancel {
        fn drop(&mut self) {
            // SAFETY: both the task and the wait hold a reference to this event.
            unsafe {
                SetEvent(self.0.as_raw_handle());
            }
        }
    }

    pub fn arm(
        dir: &Path,
        _: Option<&Path>,
    ) -> io::Result<impl std::future::Future<Output = io::Result<()>>> {
        let name: Vec<_> = dir.as_os_str().encode_wide().chain(Some(0)).collect();
        let filter = FILE_NOTIFY_CHANGE_FILE_NAME
            | FILE_NOTIFY_CHANGE_DIR_NAME
            | FILE_NOTIFY_CHANGE_LAST_WRITE;
        // SAFETY: name is a terminated UTF-16 buffer; both handles are local,
        // validated and acquired exactly once by the RAII wrappers.
        let handle = unsafe { FindFirstChangeNotificationW(name.as_ptr(), 0, filter) };
        if handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        let change = Change(handle as usize);
        let event = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
        if event.is_null() {
            return Err(io::Error::last_os_error());
        }
        let stop = Arc::new(unsafe { OwnedHandle::from_raw_handle(event) });
        let cancel = Cancel(stop.clone());
        Ok(async move {
            // Cancellation wakes the worker even if the host never writes again.
            let _cancel = cancel;
            tokio::task::spawn_blocking(move || {
                let change = change;
                let handles = [change.0 as _, stop.as_raw_handle()];
                // SAFETY: both handles remain alive across this synchronous wait.
                match unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, INFINITE) } {
                    result if result == WAIT_OBJECT_0 || result == WAIT_OBJECT_0 + 1 => Ok(()),
                    _ => Err(io::Error::last_os_error()),
                }
            })
            .await?
        })
    }
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
mod platform {
    use super::*;
    pub fn arm(_: &Path, _: Option<&Path>) -> io::Result<std::future::Ready<io::Result<()>>> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn binding_events_observe_first_publish_replace_and_removal() {
        let dir = tempfile::tempdir().unwrap();
        let sidecar = dir.path().join("session.json");
        let events = BindingEvents::file(sidecar.clone());
        for value in [Some("sid-a"), Some("sid-b"), None] {
            let signal = events.arm().unwrap();
            if let Some(value) = value {
                let temp = dir.path().join("session.tmp");
                std::fs::write(&temp, value).unwrap();
                std::fs::rename(temp, &sidecar).unwrap();
            } else {
                std::fs::remove_file(&sidecar).unwrap();
            }
            tokio::time::timeout(std::time::Duration::from_secs(2), signal)
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn opencode_events_watch_pid_scoped_notify_file() {
        let dir = tempfile::tempdir().unwrap();
        let notify = dir.path().join("events").join("opencode-4242").join("notify");
        let events = BindingEvents::file(notify.clone());

        let first = events.arm().unwrap();
        std::fs::create_dir_all(notify.parent().unwrap()).unwrap();
        std::fs::write(&notify, b"1").unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), first)
            .await
            .unwrap()
            .unwrap();

        let second = events.arm().unwrap();
        std::fs::write(&notify, b"2").unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), second)
            .await
            .unwrap()
            .unwrap();
    }
}
