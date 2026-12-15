//! Windows Dev managed-Hub control. No HTTP management endpoint.
use crate::{hub_owner::beside_db, private_file, proc_tree::ProcessOwner};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read},
    os::windows::{
        ffi::OsStrExt,
        fs::MetadataExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::{Component, Path, PathBuf, Prefix},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::windows::named_pipe::{NamedPipeServer, ServerOptions},
};
use uuid::Uuid;
use windows_sys::Win32::{
    Foundation::{LocalFree, ERROR_ALREADY_EXISTS, FILETIME, WAIT_OBJECT_0, WAIT_TIMEOUT},
    Security::{
        Authorization::{
            ConvertSecurityDescriptorToStringSecurityDescriptorW, GetNamedSecurityInfoW,
            SE_FILE_OBJECT,
        },
        DACL_SECURITY_INFORMATION,
    },
    Storage::FileSystem::{CreateDirectoryW, GetDriveTypeW, FILE_ATTRIBUTE_REPARSE_POINT},
    System::Threading::{GetProcessTimes, OpenProcess, WaitForSingleObject, PROCESS_QUERY_LIMITED_INFORMATION},
};

/// Test whether the IPv4 port can be reserved without listening. A wildcard
/// exclusive probe is conservative: WinSock can allow a specific bind to
/// coexist with an existing wildcard bind under the same user.
pub fn probe_ipv4_port(port: u16) -> io::Result<()> {
    use std::{net::{Ipv4Addr, SocketAddrV4}, os::windows::io::AsRawSocket};
    use windows_sys::Win32::Networking::WinSock::{
        setsockopt, WSAGetLastError, SO_EXCLUSIVEADDRUSE, SOCKET, SOL_SOCKET,
    };

    let socket = tokio::net::TcpSocket::new_v4()?;
    let enabled: i32 = 1; // WinSock BOOL
    // The socket owns its handle and has not been bound. WinSock reads the
    // initialized option bytes synchronously; we retain ownership throughout.
    let rc = unsafe {
        setsockopt(socket.as_raw_socket() as SOCKET, SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
            (&enabled as *const i32).cast(), std::mem::size_of_val(&enabled) as i32)
    };
    if rc != 0 {
        return Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }));
    }
    socket.bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port).into())
}

pub use oab_protocol::compat::MANAGED_HUB_FORMAT as FORMAT;
pub const SCHEMA: u32 = 2;
pub const MAX_CONTROL: usize = 16 * 1024;
pub const DRAIN_BUDGET: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Artifact {
    pub sha256: String,
    pub version: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Reservation {
    pub coordinator: ProcessOwner,
    #[serde(with = "instance_id")]
    pub instance: Uuid,
    pub artifact: Artifact,
    pub initialize_db: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Deployment {
    pub format: u32,
    pub port: u16,
    pub current: Option<Artifact>,
    pub active_instance: Option<String>,
    pub pending: Option<Reservation>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Instance {
    pub owner: ProcessOwner,
    #[serde(with = "instance_id")]
    pub id: Uuid,
    pub artifact: Artifact,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageInfo {
    pub product: String,
    pub protocol: u32,
    pub schema: u32,
    pub arch: String,
    pub version: String,
}

#[derive(Serialize, Deserialize)]
pub struct DrainRequest {
    #[serde(with = "instance_id")]
    pub drain_instance: Uuid,
    /// A missing reservation is a read-only readiness check ordered behind
    /// any earlier request on this instance's private control pipe.
    pub reservation: Option<String>,
}

mod instance_id {
    use serde::{Deserialize, Deserializer, Serializer};
    use uuid::Uuid;

    pub fn serialize<S: Serializer>(id: &Uuid, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(id)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Uuid, D::Error> {
        let text = String::deserialize(deserializer)?;
        Uuid::parse_str(&text).map_err(serde::de::Error::custom)
    }
}

#[derive(Serialize, Deserialize)]
pub struct DrainReply {
    pub accepted: bool,
}

/// Persistent files are inside a per-database, owner-only LocalAppData directory.
/// The lock is beside the canonical database so all installed launchers agree.
pub struct Layout {
    pub dir: PathBuf,
    pub switch_lock: PathBuf,
}

impl Layout {
    pub fn for_db(db: &Path) -> io::Result<Self> {
        let drive = match db.components().next() {
            Some(Component::Prefix(p)) => match p.kind() {
                Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => Some(drive),
                _ => None,
            },
            _ => None,
        };
        // DRIVE_FIXED: exclude network mappings and removable workspaces.
        if !drive.is_some_and(|drive| {
            let root = [u16::from(drive), b':' as u16, b'\\' as u16, 0];
            unsafe { GetDriveTypeW(root.as_ptr()) == 3 }
        }) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "managed Hub requires a local database path"));
        }
        let base = dirs::data_local_dir()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "LocalAppData unavailable"))?;
        let hash = Sha256::digest(
            db.to_string_lossy().to_lowercase().encode_utf16()
                .flat_map(u16::to_le_bytes).collect::<Vec<_>>(),
        );
        Ok(Self {
            dir: base.join("open-agent-bridge-hub-dev").join(format!("{hash:x}")),
            switch_lock: beside_db(db, ".oab-switch.lock")?,
        })
    }

    pub fn ensure(&self) -> io::Result<()> {
        ensure_private_dir(self.dir.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
        ensure_private_dir(&self.dir)
    }

    pub fn db_id(&self) -> &str {
        self.dir.file_name().and_then(|n| n.to_str()).expect("ASCII database digest")
    }

    pub fn journal(&self) -> PathBuf {
        self.dir.join("deployment.json")
    }

    pub fn instance(&self) -> PathBuf {
        self.dir.join("instance.json")
    }

    pub fn package(&self, sha: &str) -> io::Result<PathBuf> {
        if !valid_digest(sha) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid Hub package digest"));
        }
        Ok(self.dir.join(format!("oab-server-{sha}.exe")))
    }

    pub fn deployment(&self) -> io::Result<Option<Deployment>> {
        if !self.dir.try_exists()? {
            return Ok(None);
        }
        self.ensure()?;
        let record: Option<Deployment> = read_optional(&self.journal())?;
        if record.as_ref().is_some_and(|d| d.format != FORMAT) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "unsupported managed Hub journal"));
        }
        Ok(record)
    }
}

pub fn valid_digest(digest: &str) -> bool {
    digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn hash_file(path: &Path) -> io::Result<String> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 { break; }
        hash.update(&buffer[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

pub fn read_optional<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut buf = Vec::new();
    file.take(MAX_CONTROL as u64 + 1).read_to_end(&mut buf)?;
    if buf.len() > MAX_CONTROL {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "oversized managed Hub record"));
    }
    serde_json::from_slice(&buf).map(Some).map_err(io::Error::from)
}

pub fn write_record<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
    let encoded = serde_json::to_vec(value)?;
    if encoded.len() > MAX_CONTROL {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "oversized managed Hub record"));
    }
    private_file::replace_durable(path, &encoded)
}

fn ensure_private_dir(path: &Path) -> io::Result<()> {
    let path_wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    private_file::with_owner_attributes(true, |attrs| {
        // SAFETY: path_wide is NUL-terminated, attrs remains alive for this call.
        if unsafe { CreateDirectoryW(path_wide.as_ptr(), attrs) } != 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(ERROR_ALREADY_EXISTS as i32) { Ok(()) } else { Err(err) }
    })?;
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_dir() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "managed Hub directory is redirected"));
    }

    let mut descriptor = std::ptr::null_mut();
    // SAFETY: path and output are valid; GetNamedSecurityInfoW allocates descriptor.
    let result = unsafe {
        GetNamedSecurityInfoW(
            path_wide.as_ptr(), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION,
            std::ptr::null_mut(), std::ptr::null_mut(), std::ptr::null_mut(), std::ptr::null_mut(),
            &mut descriptor,
        )
    };
    if result != 0 {
        return Err(io::Error::from_raw_os_error(result as i32));
    }
    let mut acl = std::ptr::null_mut();
    let mut len = 0;
    // SAFETY: descriptor is live and acl/len are valid out parameters.
    let status = unsafe {
        let ok = ConvertSecurityDescriptorToStringSecurityDescriptorW(
            descriptor, 1, DACL_SECURITY_INFORMATION, &mut acl, &mut len,
        );
        let err = (ok == 0).then(io::Error::last_os_error);
        LocalFree(descriptor);
        err
    };
    if let Some(err) = status {
        return Err(err);
    }
    // Only OWNER RIGHTS, protected (do not inherit another user's ACEs).
    let text = unsafe {
        let text = String::from_utf16_lossy(std::slice::from_raw_parts(acl, len as usize));
        LocalFree(acl.cast());
        text
    };
    if !matches!(text.trim_end_matches('\0'), "D:P(A;OICI;FA;;;OW)" | "D:PAI(A;OICI;FA;;;OW)") {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "managed Hub requires an owner-only directory"));
    }
    Ok(())
}

pub fn pipe_name(instance: Uuid) -> String {
    format!(r"\\.\pipe\open-agent-bridge-managed-{}", instance.simple())
}

pub fn control_pipe(instance: Uuid) -> io::Result<NamedPipeServer> {
    private_file::with_owner_attributes(false, |attrs| {
        // SAFETY: attrs is valid for the call and the DACL is copied by Windows.
        unsafe {
            ServerOptions::new().first_pipe_instance(true).reject_remote_clients(true)
                .create_with_security_attributes_raw(pipe_name(instance), attrs.cast())
        }
    })
}

/// Pin an OS handle to the exact process before asking it to stop; PID reuse
/// cannot turn an unrelated process into a successful completion.
pub struct ProcessExit(OwnedHandle);

impl ProcessExit {
    pub fn open(owner: &ProcessOwner) -> io::Result<Self> {
        // SYNCHRONIZE right (Windows standard access rights).
        const SYNCHRONIZE: u32 = 0x0010_0000;
        if !owner.is_current(owner.pid) {
            return Err(io::Error::new(io::ErrorKind::NotFound, "Hub process owner is no longer current"));
        }
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, owner.pid) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
        let mut created: FILETIME = unsafe { std::mem::zeroed() };
        let mut exited = created;
        let mut kernel = created;
        let mut user = created;
        if unsafe { GetProcessTimes(handle.as_raw_handle(), &mut created, &mut exited, &mut kernel, &mut user) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = (u64::from(created.dwHighDateTime) << 32 | u64::from(created.dwLowDateTime)).to_string();
        if owner.proc_start != token || !owner.is_current(owner.pid) {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "Hub process owner changed"));
        }
        Ok(Self(handle))
    }

    pub fn exited(&self) -> io::Result<bool> {
        match unsafe { WaitForSingleObject(self.0.as_raw_handle(), 0) } {
            WAIT_OBJECT_0 => Ok(true),
            WAIT_TIMEOUT => Ok(false),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

pub async fn request_control(instance: &Instance, reservation: Option<Uuid>) -> io::Result<DrainReply> {
    let exchange = async {
        let mut pipe = crate::pipe_io::open_pipe_with_retry(
            &pipe_name(instance.id), &instance.owner, Duration::from_millis(350),
        ).await?;
        let mut request = serde_json::to_vec(&DrainRequest {
            drain_instance: instance.id,
            reservation: reservation.map(|id| id.to_string()),
        })?;
        request.push(b'\n');
        pipe.write_all(&request).await?;
        let mut line = String::new();
        let mut input = BufReader::new(pipe);
        crate::pipe_io::bounded_line(&mut input, &mut line, MAX_CONTROL).await?;
        serde_json::from_str(&line).map_err(io::Error::from)
    };
    tokio::time::timeout(DRAIN_BUDGET + Duration::from_secs(2), exchange)
        .await.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Hub drain outcome is not known"))?
}


#[cfg(test)]
mod vacancy_tests {
    use super::*;
    use std::net::{Ipv4Addr, TcpListener};

    #[tokio::test]
    async fn refuses_occupied_ipv4_port_and_recognizes_free_port() {
        for addr in [Ipv4Addr::LOCALHOST, Ipv4Addr::UNSPECIFIED] {
            let existing = TcpListener::bind((addr, 0)).unwrap();
            let port = existing.local_addr().unwrap().port();
            assert!(probe_ipv4_port(port).is_err());
            assert_eq!(existing.local_addr().unwrap().port(), port);
            drop(existing);
            probe_ipv4_port(port).unwrap();
        }
    }
}
