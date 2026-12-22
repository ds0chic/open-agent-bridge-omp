//! Local V4 profile and *observed* runtime identity. runtime.json is neither a lock
//! nor a pending-operation journal: only the OS leases confer write ownership.
use crate::{
    hub_owner::{beside_db, canonical_db, try_lease},
    proc_tree::{base_state_dir, ProcessOwner},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::OnceLock,
};

pub const PROTOCOL: u32 = 4;
pub const DEFAULT_PROFILE: &str = "default";
const DB: &str = "registry-v2.sqlite";
static PROFILE: OnceLock<(String, PathBuf)> = OnceLock::new();

fn windows_device(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_lowercase();
    matches!(
        stem.as_str(),
        "con" | "aux" | "prn" | "nul" | "conin$" | "conout$"
    ) || stem
        .strip_prefix("com")
        .or_else(|| stem.strip_prefix("lpt"))
        .is_some_and(|n| {
            matches!(
                n,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

#[cfg(any(windows, test))]
fn windows_database_name(name: &str) -> bool {
    // In particular, do not create a second lock name for a Win32 alias
    // (a trailing dot/space, an alternate stream, or a device).
    !name.is_empty() && !name.ends_with(['.', ' ']) && !name.contains(':') && !windows_device(name)
}

pub fn normalize_profile(name: &str) -> Result<String> {
    ensure!(
        (1..=32).contains(&name.len())
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-')),
        "profile must contain 1 to 32 ASCII letters, digits, '_' or '-'"
    );
    let name = name.to_ascii_lowercase();
    // Keep the same portable name on case-insensitive filesystems and Win32.
    ensure!(
        !windows_device(&name),
        "reserved Windows device name cannot be a profile"
    );
    Ok(name)
}

pub fn select_profile(name: &str) -> Result<()> {
    select_profile_at(name, base_state_dir())
}

/// Explicit isolation roots also isolate the control file and logs.
pub fn select_profile_at(name: &str, root: PathBuf) -> Result<()> {
    let selection = (normalize_profile(name)?, std::path::absolute(root)?);
    ensure!(
        PROFILE.get_or_init(|| selection.clone()) == &selection,
        "a profile is already selected"
    );
    Ok(())
}

pub fn profile_name() -> &'static str {
    PROFILE.get().map_or(DEFAULT_PROFILE, |v| v.0.as_str())
}

fn root() -> PathBuf {
    PROFILE
        .get()
        .map(|v| v.1.clone())
        .unwrap_or_else(base_state_dir)
}

pub fn profile_dir() -> PathBuf {
    root().join("profiles").join(profile_name())
}

pub fn ensure_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(path)
    }
    #[cfg(windows)]
    {
        ensure_dir_windows(path)
    }
}

#[cfg(windows)]
fn ensure_dir_windows(path: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::{
        Foundation::ERROR_ALREADY_EXISTS,
        Storage::FileSystem::CreateDirectoryW,
    };

    if path.as_os_str().is_empty() || path.is_dir() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            ensure_dir_windows(parent)?;
        }
    }
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    crate::private_file::with_owner_attributes(true, |attrs| unsafe {
        if CreateDirectoryW(wide.as_ptr(), attrs) != 0 {
            Ok(())
        } else {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_ALREADY_EXISTS as i32) && path.is_dir() {
                Ok(())
            } else {
                Err(err)
            }
        }
    })
}

fn select_db(
    root: &Path,
    profile: &str,
    explicit: Option<&Path>,
    last: Option<&Path>,
) -> Result<PathBuf> {
    let legacy = root.join(DB);
    let standard = root.join("profiles").join(profile).join(DB);
    let mut discovered = if standard.try_exists()? {
        Some(canonical_db(&standard)?)
    } else {
        None
    };
    if profile == DEFAULT_PROFILE && legacy.try_exists()? {
        let old = canonical_db(&legacy)?;
        ensure!(
            discovered.as_ref().is_none_or(|p| p == &old),
            "both legacy and profile databases exist; reconcile offline before starting: {} and {}",
            legacy.display(),
            standard.display()
        );
        discovered = Some(old);
    }
    let candidate = explicit
        .or(last)
        .or(discovered.as_deref())
        .unwrap_or(&standard);
    #[cfg(windows)]
    ensure!(
        candidate
            .file_name()
            .and_then(|p| p.to_str())
            .is_some_and(windows_database_name),
        "invalid or ambiguous Windows database name"
    );
    let selected = canonical_db(candidate)?;
    if let Some(found) = discovered {
        ensure!(
            found == selected,
            "database differs from this profile's existing database: {}",
            found.display()
        );
    }
    if let Some(prior) = last {
        ensure!(
            canonical_db(prior)? == selected,
            "database differs from the last binding for this profile; choose a separate profile"
        );
        ensure!(
            selected.is_file(),
            "previously bound database is missing: {}; restore the offline backup before starting",
            selected.display()
        );
    }
    // Never redirect --profile to another profile's default DB (including
    // aliases) or into an unrelated profile's directory.
    let profiles = root.join("profiles");
    if profiles.is_dir() {
        let base = fs::canonicalize(profiles)?;
        if let Ok(relative) = selected.strip_prefix(base) {
            ensure!(
                relative.iter().next().is_some_and(|part| part == profile
                    || (cfg!(windows) && part.eq_ignore_ascii_case(std::ffi::OsStr::new(profile)))),
                "database path belongs to another profile"
            );
        }
    }
    if profile != DEFAULT_PROFILE && root.is_dir() {
        let old = canonical_db(&legacy)?;
        ensure!(
            old != selected
                && !(cfg!(windows) && old.as_os_str().eq_ignore_ascii_case(selected.as_os_str())),
            "another profile may not open the default database"
        );
    }
    Ok(selected)
}

pub fn configured_db(explicit: Option<PathBuf>) -> Option<PathBuf> {
    // A profile must not adopt a different application's ambient OAB_DB.
    explicit.or_else(|| {
        (profile_name() == DEFAULT_PROFILE)
            .then(|| std::env::var_os("OAB_DB").map(PathBuf::from))
            .flatten()
    })
}

pub fn database(explicit: Option<&Path>, previous: Option<&Runtime>) -> Result<PathBuf> {
    select_db(
        &root(),
        profile_name(),
        explicit,
        previous.map(|r| r.database.as_path()),
    )
}

pub fn switch_lease() -> io::Result<File> {
    let dir = profile_dir();
    ensure_dir(&dir)?;
    try_lease(&dir.join("switch.lock"))
}

/// Also reserve the actual database during the short gap between owners,
/// including when two profiles have explicitly selected a custom --db.
pub fn database_switch_lease(db: &Path) -> io::Result<File> {
    try_lease(&beside_db(db, ".oab-switch.lock")?)
}

pub fn profile_lease() -> io::Result<File> {
    ensure_dir(&profile_dir())?;
    try_lease(&profile_dir().join("owner.lock"))
}

/// Local lifecycle commands require an exact endpoint, never a URL with
/// credentials, redirects, remote origins or implicit path/query rewriting.
pub fn local_port(url: &str) -> Result<u16> {
    let url = url.strip_suffix('/').unwrap_or(url);
    let (host, port) = url
        .rsplit_once(':')
        .context("supply a local http://127.0.0.1:PORT endpoint")?;
    ensure!(
        host.eq_ignore_ascii_case("http://127.0.0.1")
            || host.eq_ignore_ascii_case("http://localhost"),
        "Hub lifecycle requires http://127.0.0.1:PORT"
    );
    let p = port.parse::<u16>()?;
    ensure!(p != 0 && p.to_string() == port, "invalid Hub port");
    Ok(p)
}

pub fn base_url(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

pub fn requested_port(
    configured: Option<&str>,
    port: Option<u16>,
    prior: Option<&Runtime>,
) -> Result<u16> {
    let from_url = configured.map(local_port).transpose()?;
    ensure!(
        port.is_none() || from_url.is_none() || port == from_url,
        "conflicting --port/OAB_PORT and backend URL"
    );
    let p = port
        .or(from_url)
        .or_else(|| prior.map(|r| r.port))
        .or_else(|| (profile_name() == DEFAULT_PROFILE).then_some(4999))
        .context("supply --port or --backend-url for a new non-default profile")?;
    ensure!(p != 0, "port must be nonzero");
    Ok(p)
}

pub fn resolve_backend(configured: Option<String>, port: Option<u16>) -> Result<String> {
    if let (Some(url), None, DEFAULT_PROFILE) = (configured.as_ref(), port, profile_name()) {
        return Ok(url.clone()); // Existing explicit remote client URLs remain valid.
    }
    let prior = read_runtime()?;
    let p = requested_port(configured.as_deref(), port, prior.as_ref())?;
    ensure!(
        profile_name() == DEFAULT_PROFILE || prior.is_none_or(|r| r.port == p),
        "requested endpoint does not match the selected profile's runtime"
    );
    Ok(base_url(p))
}

pub fn hash_file(path: &Path) -> Result<String> {
    let mut f =
        File::open(path).with_context(|| format!("open Hub executable {}", path.display()))?;
    ensure!(
        f.metadata()?.is_file(),
        "Hub executable is not a regular file"
    );
    let mut h = Sha256::new();
    let mut b = [0; 64 * 1024];
    loop {
        let n = f.read(&mut b)?;
        if n == 0 {
            break;
        }
        h.update(&b[..n]);
    }
    Ok(format!("{:x}", h.finalize()))
}

/// One word of a command as a person must type it, in PowerShell or a POSIX shell.
fn shell_word(word: &str, powershell: bool) -> String {
    // `fs::canonicalize` returns \\?\C:\..., which PowerShell 5.1 cannot run.
    let word = word
        .strip_prefix(r"\\?\")
        .filter(|rest| powershell && rest.as_bytes().get(1) == Some(&b':'))
        .unwrap_or(word);
    let plain = |c: char| c.is_ascii_alphanumeric() || "/._-:=".contains(c) || (powershell && c == '\\');
    if !word.is_empty() && word.chars().all(plain) {
        return word.to_owned();
    }
    let mut quoted = String::from("'");
    for c in word.chars() {
        match c {
            '\'' if !powershell => quoted.push_str(r"'\'"),
            // PowerShell ends the string at typographic quotes as well.
            '\'' | '\u{2018}'..='\u{201b}' if powershell => quoted.push(c),
            _ => {}
        }
        quoted.push(c);
    }
    quoted + "'"
}

/// An `oab` command for this profile, with the `oab` of the same package as `server`.
pub fn oab_command(server: &Path, args: &[&str]) -> String {
    let cli = server.with_file_name(format!("oab{}", std::env::consts::EXE_SUFFIX));
    let cli = if cli.is_file() { cli.display().to_string() } else { "oab".into() };
    let mut command = shell_word(&cli, cfg!(windows));
    if cfg!(windows) && command.starts_with('\'') {
        command.insert_str(0, "& ");
    }
    let profile = format!("--profile={}", profile_name());
    for (i, arg) in args.iter().enumerate() {
        command = command + " " + &shell_word(arg, cfg!(windows));
        if i == 0 {
            command = command + " " + &profile;
        }
    }
    command
}

/// The command by which a person starts `server`, and migrates `db` if it is older.
pub fn up_command(server: &Path, sha256: &str, port: u16, db: &Path) -> String {
    let (port, path, db_path) = (port.to_string(), server.display().to_string(), db.display().to_string());
    let mut args = vec!["up", "--port", &port, "--binary", &path, "--sha256", sha256];
    let previous = read_runtime().ok().flatten();
    if !database(configured_db(None).as_deref(), previous.as_ref()).is_ok_and(|known| known == db) {
        args.extend(["--db", &db_path]);
    }
    oab_command(server, &args)
}

pub fn path_id(path: &Path) -> Result<String> {
    let path = path.to_str().context("Hub database path must be UTF-8")?;
    Ok(format!("{:x}", Sha256::digest(path.as_bytes())))
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Settings {
    pub no_tailscale: bool,
    pub peer_port: Option<u16>,
    pub allow_tags: Vec<String>,
    pub allow_tailnet: bool,
    pub tailscale_bin: Option<PathBuf>,
}

// Deliberately not Debug: contains a per-process control token.
#[derive(Clone, Serialize, Deserialize)]
pub struct Runtime {
    pub profile: String,
    pub port: u16,
    pub protocol: u32,
    pub schema: u32,
    pub pid: u32,
    pub proc_start: String,
    pub pid_domain: String,
    pub instance_id: String,
    pub started_at: i64,
    pub admin_token: String,
    pub sha256: String,
    pub binary: PathBuf,
    pub version: String,
    pub database: PathBuf,
    pub database_id: String,
    pub settings: Settings,
}

impl Runtime {
    pub fn owner(&self) -> ProcessOwner {
        ProcessOwner {
            pid: self.pid,
            proc_start: self.proc_start.clone(),
            pid_domain: self.pid_domain.clone(),
        }
    }
    pub fn health(&self) -> Value {
        json!({"profile": self.profile, "port": self.port, "protocol": self.protocol, "schema": self.schema,
            "pid": self.pid, "procStart": self.proc_start, "pidDomain":self.pid_domain, "instanceId": self.instance_id,
            "sha256": self.sha256, "databaseId": self.database_id, "startedAt":self.started_at})
    }
    pub fn publish(&self) -> Result<()> {
        let dir = profile_dir();
        ensure_dir(&dir)?;
        let bytes = serde_json::to_vec(self)?;
        let path = dir.join("runtime.json");
        #[cfg(windows)]
        crate::private_file::replace_durable(&path, &bytes)?;
        #[cfg(unix)]
        {
            crate::private_file::replace(&path, &bytes)?;
            File::open(&dir)?.sync_all()?;
        }
        Ok(())
    }
}

fn open_runtime_file(path: &Path) -> io::Result<Option<File>> {
    for attempt in 0..5 {
        match File::open(path) {
            Ok(f) => return Ok(Some(f)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            #[cfg(windows)]
            Err(e)
                if matches!(e.raw_os_error(), Some(32 | 5)) && attempt < 4 =>
            {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            Err(e) => {
                let _ = attempt;
                return Err(e);
            }
        }
    }
    unreachable!()
}

pub fn read_runtime() -> Result<Option<Runtime>> {
    let path = profile_dir().join("runtime.json");
    let Some(f) = open_runtime_file(&path)? else {
        return Ok(None);
    };
    let r: Runtime = serde_json::from_reader(f).with_context(|| {
        format!(
            "invalid {}: check the offline profile before restarting",
            path.display()
        )
    })?;
    ensure!(
        r.profile == profile_name()
            && r.protocol == PROTOCOL
            && r.port != 0
            && r.database.is_absolute()
            && path_id(&r.database)? == r.database_id
            && r.binary.is_absolute()
            && r.pid != 0
            && !r.proc_start.is_empty()
            && r.sha256.len() == 64
            && r.sha256.bytes().all(|c| c.is_ascii_hexdigit())
            && uuid::Uuid::parse_str(&r.instance_id).is_ok()
            && uuid::Uuid::parse_str(&r.admin_token).is_ok(),
        "runtime does not identify this V4 profile; verify the offline profile"
    );
    Ok(Some(r))
}

pub fn log_path(name: &str) -> PathBuf {
    profile_dir().join("logs").join(name)
}

/// Rotate once at process launch, never between writes or while a stdio
/// request is active. Retain one previous generation at the 4 MiB threshold.
pub fn open_log(name: &str) -> io::Result<File> {
    if Path::new(name).file_name() != Some(std::ffi::OsStr::new(name)) || !name.ends_with(".log") {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    open_log_at(&log_path(name))
}

fn open_log_at(path: &Path) -> io::Result<File> {
    ensure_dir(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
    if fs::metadata(path).is_ok_and(|m| m.len() >= 4 * 1024 * 1024) {
        // Replace the backup in one operation; a failed rotation must not erase it.
        match fs::rename(path, path.with_extension("log.1")) {
            Ok(()) => {}
            #[cfg(windows)]
            Err(e) if e.raw_os_error() == Some(
                windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32,
            ) => {} // An existing reader may deny delete sharing but still allow appends.
            Err(e) => return Err(e),
        }
    }
    let mut opts = File::options();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

pub fn tail_log(name: &str) -> String {
    use std::io::{Seek, SeekFrom};
    let Ok(mut f) = File::open(log_path(name)) else {
        return String::new();
    };
    let length = f.metadata().map_or(0, |m| m.len());
    let _ = f.seek(SeekFrom::Start(length.saturating_sub(64 * 1024)));
    let mut tail = Vec::new();
    let _ = f.take(64 * 1024).read_to_end(&mut tail);
    let text = String::from_utf8_lossy(&tail);
    let mut lines = text.lines().rev().take(30).collect::<Vec<_>>();
    lines.reverse();
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn rotation_does_not_hide_unrelated_errors() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("writer.log");
        File::create(&log).unwrap().set_len(4 * 1024 * 1024).unwrap();
        fs::create_dir(log.with_extension("log.1")).unwrap();
        assert!(open_log_at(&log).is_err());
        assert_eq!(fs::metadata(log).unwrap().len(), 4 * 1024 * 1024);
    }

    #[cfg(windows)]
    #[test]
    fn sharing_violation_defers_rotation_without_losing_backup() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_READ, FILE_SHARE_WRITE};
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("writer.log");
        let backup = log.with_extension("log.1");
        let limit = 4 * 1024 * 1024;
        File::create(&log).unwrap().set_len(limit).unwrap();
        fs::write(&backup, b"previous").unwrap();
        let reader = File::options()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .open(&log)
            .unwrap();
        open_log_at(&log).unwrap().write_all(b"x").unwrap();
        assert_eq!(fs::metadata(&log).unwrap().len(), limit + 1);
        assert_eq!(fs::read(&backup).unwrap(), b"previous");
        drop(reader);
        drop(open_log_at(&log).unwrap());
        assert_eq!(fs::metadata(log).unwrap().len(), 0);
        assert_eq!(fs::metadata(backup).unwrap().len(), limit + 1);
    }

    #[test]
    fn portable_names_are_normalized_and_unambiguous() {
        assert_eq!(normalize_profile("Lab_DEV-12").unwrap(), "lab_dev-12");
        assert!(normalize_profile(&"x".repeat(32)).is_ok());
        for bad in [
            "",
            "../x",
            "lab/1",
            "a.b",
            "a b",
            "a:",
            "CON",
            "Nul",
            "COM1",
            "Lpt9",
            "Δ",
            &"x".repeat(33),
        ] {
            assert!(normalize_profile(bad).is_err(), "{bad}");
        }
    }
    #[test]
    fn windows_database_names_cannot_alias_a_device_stream_or_lease() {
        for bad in [
            "NUL.sqlite",
            "COM1.db",
            "lpt²",
            "AUX .db",
            "db:",
            "hub.sqlite:alt",
            "db.",
            "db ",
        ] {
            assert!(!windows_database_name(bad), "{bad}");
        }
        for good in ["registry-v2.sqlite", "COM10.db", "dev-数据库.db", ".db"] {
            assert!(windows_database_name(good), "{good}");
        }
    }
    #[test]
    fn legacy_database_wins_or_reports_ambiguous_bindings() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let legacy = root.join(DB);
        let current = root.join("profiles/default").join(DB);
        fs::write(&legacy, b"legacy fixture").unwrap();
        let found = select_db(root, "default", None, None).unwrap();
        assert_eq!(found, fs::canonicalize(&legacy).unwrap());
        assert!(!current.exists());
        assert!(select_db(root, "dev", Some(&legacy), None).is_err());
        assert_ne!(select_db(root, "dev", None, None).unwrap(), found);
        fs::create_dir_all(current.parent().unwrap()).unwrap();
        fs::write(&current, b"ambiguous").unwrap();
        assert!(select_db(root, "default", None, None).is_err());
        assert!(select_db(root, "default", Some(&current), None).is_err());
        assert_eq!(fs::read(&legacy).unwrap(), b"legacy fixture");
    }
    #[test]
    fn switching_reserves_the_canonical_db_across_profiles() {
        let temp = tempfile::tempdir().unwrap();
        let a = select_db(temp.path(), "dev", None, None).unwrap();
        let b = select_db(temp.path(), "other", None, None).unwrap();
        assert!(select_db(temp.path(), "other", Some(&a), None).is_err());
        let lock = database_switch_lease(&a).unwrap();
        assert_eq!(
            database_switch_lease(&a).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(database_switch_lease(&b).is_ok());
        drop(lock);
        assert!(database_switch_lease(&a).is_ok());
        assert!(!a.exists());
        assert!(!b.exists());
    }

    #[test]
    fn printed_commands_survive_the_shell_they_are_typed_in() {
        for (word, posix, powershell) in [
            ("/opt/oab-2.5/oab-server", "/opt/oab-2.5/oab-server", "/opt/oab-2.5/oab-server"),
            (r"C:\OAB\oab.exe", r"'C:\OAB\oab.exe'", r"C:\OAB\oab.exe"),
            (r"\\?\C:\My OAB\oab.exe", r"'\\?\C:\My OAB\oab.exe'", r"'C:\My OAB\oab.exe'"),
            (r"\\?\UNC\nas\oab", r"'\\?\UNC\nas\oab'", r"'\\?\UNC\nas\oab'"),
            ("it's $HOME", r"'it'\''s $HOME'", "'it''s $HOME'"),
            ("a’b", "'a’b'", "'a’’b'"),
            ("a;b`c", "'a;b`c'", "'a;b`c'"),
            ("", "''", "''"),
        ] {
            assert_eq!(shell_word(word, false), posix);
            assert_eq!(shell_word(word, true), powershell);
        }
        #[cfg(unix)]
        {
            let word = "a 'quoted' $PATH `id` \\ \"x\" 目录\n";
            let out = std::process::Command::new("sh").arg("-c")
                .arg(format!("printf %s {}", shell_word(word, false))).output().unwrap();
            assert_eq!(String::from_utf8(out.stdout).unwrap(), word);
        }
    }

    #[test]
    fn runtime_never_silently_replaces_missing_database() {
        let temp = tempfile::tempdir().unwrap();
        let prior = temp.path().join("missing.sqlite");
        assert!(select_db(temp.path(), "work", None, Some(&prior)).is_err());
        assert!(!prior.exists());
    }
    #[test]
    fn exact_local_url_and_port_validation() {
        assert_eq!(local_port("http://localhost:88/").unwrap(), 88);
        assert_eq!(local_port("http://127.0.0.1:5002").unwrap(), 5002);
        for bad in [
            "https://127.0.0.1:5002",
            "http://localhost",
            "http://localhost:0",
            "http://localhost:123/health",
            "http://localhost:123/?x=1",
            "http://user@localhost:123",
            "http://192.0.2.1:80",
        ] {
            assert!(local_port(bad).is_err(), "{bad}");
        }
        assert!(requested_port(Some("http://localhost:4999"), Some(5002), None).is_err());
    }
}
