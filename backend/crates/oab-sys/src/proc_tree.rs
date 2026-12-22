use oab_protocol::api::ProcessNode;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

pub fn session_runtime_dir() -> PathBuf {
    if crate::hub::profile_name() != crate::hub::DEFAULT_PROFILE {
        return crate::hub::profile_dir().join("run");
    }
    if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
        if !xdg.trim().is_empty() {
            return PathBuf::from(xdg).join("open-agent-bridge");
        }
    }
    #[cfg(windows)]
    {
        if let Ok(local) = std::env::var("LOCALAPPDATA") {
            if !local.trim().is_empty() {
                return PathBuf::from(local)
                    .join("open-agent-bridge")
                    .join("run");
            }
        }
    }
    std::env::temp_dir().join("open-agent-bridge")
}

pub fn state_dir() -> PathBuf {
    if crate::hub::profile_name() == crate::hub::DEFAULT_PROFILE {
        base_state_dir()
    } else {
        crate::hub::profile_dir().join("state")
    }
}

pub fn base_state_dir() -> PathBuf {
    if let Ok(override_dir) = std::env::var("AGENT_BRIDGE_STATE_DIR") {
        if !override_dir.trim().is_empty() {
            return PathBuf::from(override_dir);
        }
    }
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".open-agent-bridge")
}

/// The `connectors/` directory that ships with this build, found beside the executable or
/// in one of its ancestors. The current directory is never searched: a project could
/// otherwise substitute the extensions that setup installs (RC-8, AST-05).
pub fn find_connectors_dir() -> Option<PathBuf> {
    if let Ok(exe) = std::env::current_exe() {
        for ancestor in exe.ancestors() {
            let cand = ancestor.join("connectors");
            if cand.is_dir() {
                return Some(cand);
            }
        }
    }
    None
}

pub fn local_hostname() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "localhost".to_string())
}

pub fn local_pid_domain() -> String {
    let platform = if cfg!(windows) {
        "win32"
    } else if cfg!(target_os = "macos") {
        "darwin"
    } else {
        "linux"
    };
    format!("{platform}:{}", local_hostname().to_lowercase())
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessOwner {
    pub pid: u32,
    pub proc_start: String,
    pub pid_domain: String,
}

impl ProcessOwner {
    pub fn capture(pid: u32) -> Option<Self> {
        Some(Self { pid, proc_start: process_creation_token(pid)?, pid_domain: local_pid_domain() })
    }

    pub fn is_current(&self, pid: u32) -> bool {
        self.pid == pid && self.pid_domain == local_pid_domain()
            && process_creation_token(pid).as_ref() == Some(&self.proc_start)
    }
}

/// Resolve the loopback listener before publishing a native thread. On Windows the
/// `.cmd` launcher and the process serving the socket normally have different PIDs.
pub fn listener_in_tree(port: u16, root: ProcessOwner) -> std::io::Result<ProcessOwner> {
    let pid = listener_pid(port)?;
    let tree = ProcessSnapshot::capture();
    if !root.is_current(root.pid) || !tree.ancestry(pid, tree.by_pid.len()).iter().any(|p| p.pid == root.pid) {
        return Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "listener does not belong to the launched app-server"));
    }
    ProcessOwner::capture(pid).ok_or_else(|| std::io::ErrorKind::NotFound.into())
}

#[cfg(windows)]
fn listener_pid(port: u16) -> std::io::Result<u32> {
    use windows_sys::Win32::{Foundation::ERROR_INSUFFICIENT_BUFFER, NetworkManagement::IpHelper::{GetTcpTable2, MIB_TCPTABLE2}};
    let mut bytes = 0;
    let mut buffer = Vec::<u32>::new();
    loop {
        let table = if buffer.is_empty() { std::ptr::null_mut() } else { buffer.as_mut_ptr().cast::<MIB_TCPTABLE2>() };
        let status = unsafe { GetTcpTable2(table, &mut bytes, 0) };
        if status == ERROR_INSUFFICIENT_BUFFER { buffer.resize((bytes as usize).div_ceil(4), 0); continue; }
        if status != 0 { return Err(std::io::Error::from_raw_os_error(status as i32)); }
        let rows = unsafe { std::slice::from_raw_parts(std::ptr::addr_of!((*table).table).cast::<windows_sys::Win32::NetworkManagement::IpHelper::MIB_TCPROW2>(), (*table).dwNumEntries as usize) };
        return rows.iter().find(|r| r.dwState==2 && r.dwLocalAddr.to_ne_bytes()==[127,0,0,1] && u16::from_be(r.dwLocalPort as u16)==port)
            .map(|r| r.dwOwningPid).ok_or_else(|| std::io::ErrorKind::NotFound.into());
    }
}

#[cfg(target_os="linux")]
fn listener_pid(port: u16) -> std::io::Result<u32> {
    let address = format!("0100007F:{port:04X}");
    let table = std::fs::read_to_string("/proc/net/tcp")?;
    let inode = table.lines().filter_map(|line| {
        let mut fields=line.split_whitespace();
        (fields.nth(1)==Some(address.as_str()) && fields.nth(1)==Some("0A")).then(||fields.nth(5)).flatten()
    }).next().ok_or(std::io::ErrorKind::NotFound)?;
    let socket = PathBuf::from(format!("socket:[{inode}]"));
    for entry in std::fs::read_dir("/proc")? {
        let entry=entry?;
        let Ok(pid)=entry.file_name().to_string_lossy().parse() else { continue };
        let Ok(fds)=std::fs::read_dir(entry.path().join("fd")) else { continue };
        if fds.flatten().any(|fd| std::fs::read_link(fd.path()).is_ok_and(|p|p==socket)) { return Ok(pid); }
    }
    Err(std::io::ErrorKind::NotFound.into())
}

#[cfg(all(unix, not(target_os="linux")))]
fn listener_pid(port: u16) -> std::io::Result<u32> {
    let out=std::process::Command::new("/usr/sbin/lsof").args(["-nP","-a","-sTCP:LISTEN","-Fp",&format!("-iTCP@127.0.0.1:{port}")]).output()?;
    String::from_utf8_lossy(&out.stdout).lines().find_map(|line|line.strip_prefix('p')?.parse().ok()).ok_or_else(||std::io::ErrorKind::NotFound.into())
}

pub fn is_shell_exe(name: &str) -> bool {
    let lower = name.to_lowercase();
    matches!(
        lower.as_str(),
        "cmd.exe"
            | "cmd"
            | "powershell.exe"
            | "powershell"
            | "pwsh.exe"
            | "pwsh"
            | "bash.exe"
            | "bash"
            | "sh.exe"
            | "sh"
            | "zsh"
            | "dash"
            | "env"
            | "conhost.exe"
    )
}

#[derive(Debug, Clone, Default)]
pub struct ProcessSnapshot {
    pub by_pid: HashMap<u32, ProcessNode>,
}

impl ProcessSnapshot {
    pub fn capture() -> Self {
        capture_platform_snapshot()
    }

    pub fn from_nodes(nodes: Vec<ProcessNode>) -> Self {
        let mut by_pid = HashMap::with_capacity(nodes.len());
        for n in nodes {
            by_pid.insert(n.pid, n);
        }
        Self { by_pid }
    }

    pub fn parent_of(&self, pid: u32) -> u32 {
        self.by_pid.get(&pid).map(|node| node.ppid).unwrap_or(0)
    }

    pub fn is_alive(&self, pid: u32) -> bool {
        if pid == 0 {
            return false;
        }
        self.by_pid.contains_key(&pid) || is_pid_alive_os(pid)
    }

    pub fn ancestry(&self, start_pid: u32, max_depth: usize) -> Vec<ProcessNode> {
        let mut chain = Vec::new();
        let mut visited = HashSet::new();
        let mut cursor = start_pid;
        for _ in 0..max_depth {
            if cursor == 0 || !visited.insert(cursor) {
                break;
            }
            let Some(node) = self.by_pid.get(&cursor) else {
                break;
            };
            chain.push(node.clone());
            if node.ppid == 0 || node.ppid == cursor {
                break;
            }
            cursor = node.ppid;
        }
        chain
    }

    pub fn find_non_shell_ancestor(&self, start_pid: u32, max_depth: usize) -> Option<ProcessNode> {
        let mut visited = HashSet::new();
        let mut cursor = start_pid;
        for _ in 0..max_depth {
            if cursor == 0 || !visited.insert(cursor) {
                break;
            }
            let node = self.by_pid.get(&cursor)?;
            if !is_shell_exe(&node.exe_name) {
                return Some(node.clone());
            }
            cursor = node.ppid;
        }
        None
    }

    pub fn matching_exe(&self, predicate: impl Fn(&str) -> bool) -> Vec<ProcessNode> {
        let mut out: Vec<ProcessNode> = self
            .by_pid
            .values()
            .filter(|n| predicate(&n.exe_name))
            .cloned()
            .collect();
        out.sort_by_key(|n| n.pid);
        out
    }
}

/// Keep the handles this process was started with out of its own children.
/// Windows hands every inheritable handle to every child, so one that outlives
/// us (the Hub, the panel) kept the pipe of whoever reads our output open:
/// `$x = oab up` never returned. A shell in between passes its own pipe down
/// under an unknown number, hence all handles and not only the standard three.
/// Call once at startup. Stdio chosen for a child is duplicated by std later.
pub fn keep_inherited_handles_private() {
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::Foundation::{GetHandleInformation, SetHandleInformation, HANDLE_FLAG_INHERIT};
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessHandleCount};
        let (mut open, mut flags) = (0, 0);
        GetProcessHandleCount(GetCurrentProcess(), &mut open);
        // Handle values are multiples of four, and inherited ones keep the
        // value they had in the parent. Stop once every open one was seen.
        for value in (4..=0x4_0000_usize).step_by(4) {
            if open == 0 {
                break;
            }
            let handle = value as *mut std::ffi::c_void;
            if GetHandleInformation(handle, &mut flags) != 0 {
                open -= 1;
                if flags & HANDLE_FLAG_INHERIT != 0 {
                    SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0);
                }
            }
        }
    }
}

#[cfg(windows)]
fn find_windows_process_entry<T>(
    mut visit: impl FnMut(&windows_sys::Win32::System::Diagnostics::ToolHelp::PROCESSENTRY32W) -> Option<T>,
) -> Option<T> {
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, Process32FirstW, Process32NextW, PROCESSENTRY32W,
        TH32CS_SNAPPROCESS,
    };

    unsafe {
        let snap = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
        if snap == INVALID_HANDLE_VALUE {
            return None;
        }
        let mut found = None;
        let mut entry: PROCESSENTRY32W = std::mem::zeroed();
        entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;
        if Process32FirstW(snap, &mut entry) != 0 {
            loop {
                found = visit(&entry);
                if found.is_some() || Process32NextW(snap, &mut entry) == 0 {
                    break;
                }
            }
        }
        CloseHandle(snap);
        found
    }
}

#[cfg(windows)]
fn capture_platform_snapshot() -> ProcessSnapshot {
    let mut by_pid = HashMap::new();
    let _: Option<()> = find_windows_process_entry(|entry| {
        let len = entry
            .szExeFile
            .iter()
            .position(|&c| c == 0)
            .unwrap_or(entry.szExeFile.len());
        by_pid.insert(
            entry.th32ProcessID,
            ProcessNode {
                pid: entry.th32ProcessID,
                ppid: entry.th32ParentProcessID,
                exe_name: String::from_utf16_lossy(&entry.szExeFile[..len]),
            },
        );
        None
    });
    ProcessSnapshot { by_pid }
}

#[cfg(not(windows))]
fn capture_platform_snapshot() -> ProcessSnapshot {
    let mut by_pid = HashMap::new();
    if let Ok(output) = std::process::Command::new("ps")
        .args(["-eo", "pid=,ppid=,comm="])
        .output()
    {
        if output.status.success() {
            let text = String::from_utf8_lossy(&output.stdout);
            for line in text.lines() {
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.len() >= 3 {
                    if let (Ok(pid), Ok(ppid)) = (parts[0].parse::<u32>(), parts[1].parse::<u32>()) {
                        let exe_name = parts[2..].join(" ");
                        by_pid.insert(pid, ProcessNode { pid, ppid, exe_name });
                    }
                }
            }
        }
    }
    ProcessSnapshot { by_pid }
}

#[cfg(windows)]
pub fn is_pid_alive_os(pid: u32) -> bool {
    use windows_sys::Win32::Foundation::{CloseHandle, STILL_ACTIVE};
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };

    if pid == 0 {
        return false;
    }
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            return false;
        }
        let mut exit_code: u32 = 0;
        let ok = GetExitCodeProcess(handle, &mut exit_code) != 0;
        CloseHandle(handle);
        ok && exit_code == STILL_ACTIVE as u32
    }
}

#[cfg(not(windows))]
pub fn is_pid_alive_os(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    std::path::Path::new(&format!("/proc/{pid}")).exists()
}

#[cfg(windows)]
pub fn process_creation_token(pid: u32) -> Option<String> {
    use windows_sys::Win32::Foundation::{CloseHandle, FILETIME, STILL_ACTIVE};
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };

    if pid == 0 {
        return None;
    }
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            return None;
        }
        let mut exit_code: u32 = 0;
        let active = GetExitCodeProcess(handle, &mut exit_code) != 0 && exit_code == STILL_ACTIVE as u32;
        if !active {
            CloseHandle(handle);
            return None;
        }
        let mut creation: FILETIME = std::mem::zeroed();
        let mut exit_t: FILETIME = std::mem::zeroed();
        let mut kernel: FILETIME = std::mem::zeroed();
        let mut user: FILETIME = std::mem::zeroed();
        let ok = GetProcessTimes(handle, &mut creation, &mut exit_t, &mut kernel, &mut user) != 0;
        CloseHandle(handle);
        if !ok || (exit_t.dwHighDateTime != 0 || exit_t.dwLowDateTime != 0) {
            return None;
        }
        let filetime = ((creation.dwHighDateTime as u64) << 32) | (creation.dwLowDateTime as u64);
        Some(filetime.to_string())
    }
}

#[cfg(target_os="linux")]
pub fn process_creation_token(pid: u32) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields=stat.rsplit_once(')')?.1.split_whitespace();
    if matches!(fields.next()?, "Z" | "X" | "x") { return None; }
    fields.nth(18).map(str::to_owned)
}

#[cfg(all(unix, not(target_os="linux")))]
pub fn process_creation_token(pid: u32) -> Option<String> {
    let output = std::process::Command::new("/bin/ps").env("LC_ALL", "C")
        .args(["-o", "lstart=", "-p", &pid.to_string()]).output().ok()?;
    let token = std::str::from_utf8(&output.stdout).ok()?.trim();
    (output.status.success() && !token.is_empty()).then(|| token.to_owned())
}

#[cfg(windows)]
pub fn list_named_pipes() -> Vec<String> {
    let mut pipes = Vec::new();
    if let Ok(entries) = std::fs::read_dir(r"\\.\pipe\") {
        for entry in entries.flatten() {
            if let Some(name) = entry.file_name().to_str() {
                pipes.push(name.to_string());
            }
        }
    }
    pipes
}

#[cfg(not(windows))]
pub fn list_named_pipes() -> Vec<String> {
    Vec::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    #[expect(clippy::zombie_processes, reason = "outliving its parent is the point")]
    fn a_child_that_outlives_us_does_not_hold_our_callers_output() {
        use std::process::{Command, Stdio};
        const NAME: &str = "proc_tree::tests::a_child_that_outlives_us_does_not_hold_our_callers_output";
        const STAGE: &str = "OAB_TEST_OUTLIVED";
        let this_test = |stage: &str| {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command.args(["--exact", NAME]).env(STAGE, stage);
            command
        };
        let quiet = |command: &mut Command| {
            command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap()
        };
        match std::env::var(STAGE).as_deref() {
            // The caller's shell: its pipe reaches the next stage as a stray handle.
            Ok("shell") => assert!(quiet(&mut this_test("oab")).wait().unwrap().success()),
            Ok(_) => {
                keep_inherited_handles_private();
                // Children that should share our output still do.
                assert!(Command::new("cmd").args(["/c", "echo", "shared-output"]).status().unwrap().success());
                quiet(Command::new("ping").args(["-n", "30", "127.0.0.1"]));
            }
            Err(_) => for stage in ["oab", "shell"] {
                let started = std::time::Instant::now();
                let output = this_test(stage).output().unwrap();
                assert!(output.status.success());
                assert_eq!(String::from_utf8_lossy(&output.stdout).contains("shared-output"), stage == "oab");
                assert!(started.elapsed().as_secs() < 15, "{stage}: the child kept our caller's pipe open");
            },
        }
    }

    #[test]
    fn rc10_listener_is_bound_to_its_owning_process() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let owner = ProcessOwner::capture(std::process::id()).unwrap();
        assert_eq!(listener_in_tree(listener.local_addr().unwrap().port(), owner.clone()).unwrap(), owner);
    }

    #[test]
    fn win32_snapshot_and_creation_token_for_self() {
        let my_pid = std::process::id();
        let snap = ProcessSnapshot::capture();
        assert!(snap.is_alive(my_pid));
        let chain = snap.ancestry(my_pid, 6);
        assert!(!chain.is_empty());
        assert_eq!(chain[0].pid, my_pid);

        #[cfg(windows)]
        {
            let token = process_creation_token(my_pid).expect("self FILETIME token");
            assert!(token.len() >= 15);
            assert!(token.chars().all(|c| c.is_ascii_digit()));
            assert!(process_creation_token(999_999_999).is_none());
        }
    }

    #[test]
    fn find_non_shell_ancestor_skips_shells() {
        let snap = ProcessSnapshot::from_nodes(vec![
            ProcessNode { pid: 100, ppid: 50, exe_name: "pwsh.exe".into() },
            ProcessNode { pid: 50, ppid: 10, exe_name: "cmd.exe".into() },
            ProcessNode { pid: 10, ppid: 1, exe_name: "language_server.exe".into() },
            ProcessNode { pid: 1, ppid: 0, exe_name: "Antigravity.exe".into() },
        ]);
        let found = snap.find_non_shell_ancestor(100, 6).unwrap();
        assert_eq!(found.pid, 10);
        assert_eq!(found.exe_name, "language_server.exe");
    }
}
