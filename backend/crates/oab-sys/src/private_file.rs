use std::{fs::File, io, io::Write, path::Path};

/// Set permissions before writing the credential, including on the temporary file.
pub fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    replace_impl(path, bytes, false)
}

#[cfg(windows)]
pub fn replace_durable(path: &Path, bytes: &[u8]) -> io::Result<()> {
    replace_impl(path, bytes, true)
}

fn replace_impl(path: &Path, bytes: &[u8], durable: bool) -> io::Result<()> {
    let dir = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    std::fs::create_dir_all(dir)?;
    let mut temp = tempfile::Builder::new().prefix(".oab-").make_in(dir, create)?;
    temp.write_all(bytes)?;
    if durable {
        temp.as_file().sync_all()?;
    }
    #[cfg(unix)]
    {
        temp.persist(path).map_err(|e| e.error)?;
        Ok(())
    }
    #[cfg(windows)]
    {
        replace_windows(temp, path, durable)
    }
}

#[cfg(unix)]
fn create(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    File::options().write(true).create_new(true).mode(0o600).open(path)
}

#[cfg(windows)]
pub(crate) fn with_owner_attributes<T>(
    directory: bool,
    f: impl FnOnce(*mut windows_sys::Win32::Security::SECURITY_ATTRIBUTES) -> io::Result<T>,
) -> io::Result<T> {
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::{Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW, SECURITY_ATTRIBUTES},
    };
    // Protected DACL. OWNER RIGHTS without inherited ACEs.
    let rule = if directory { "D:P(A;OICI;FA;;;OW)" } else { "D:P(A;;FA;;;OW)" };
    let sddl: Vec<u16> = rule.encode_utf16().chain([0]).collect();
    let mut descriptor = std::ptr::null_mut();
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl.as_ptr(), 1, &mut descriptor, std::ptr::null_mut()) == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut attrs = SECURITY_ATTRIBUTES { nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor, bInheritHandle: 0 };
        let result = f(&mut attrs);
        LocalFree(descriptor);
        result
    }
}

#[cfg(windows)]
fn create(path: &Path) -> io::Result<File> {
    use std::os::windows::{ffi::OsStrExt, io::FromRawHandle};
    use windows_sys::Win32::{
        Foundation::{GENERIC_WRITE, INVALID_HANDLE_VALUE},
        Storage::FileSystem::{
            CreateFileW, CREATE_NEW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_DELETE, FILE_SHARE_READ,
        },
    };
    let path: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    with_owner_attributes(false, |attrs| unsafe {
        let handle = CreateFileW(
            path.as_ptr(),
            GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_DELETE,
            attrs,
            CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL,
            std::ptr::null_mut(),
        );
        if handle == INVALID_HANDLE_VALUE {
            Err(io::Error::last_os_error())
        } else {
            Ok(File::from_raw_handle(handle))
        }
    })
}

#[cfg(windows)]
fn replace_windows(
    temp: tempfile::NamedTempFile,
    path: &Path,
    durable: bool,
) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::{
        Foundation::{ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION},
        Storage::FileSystem::{MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH},
    };

    // Close the Win32 HANDLE before renaming so MoveFileExW never hits our own handle.
    let temp_path = temp.into_temp_path();
    let src: Vec<u16> = temp_path.as_os_str().encode_wide().chain([0]).collect();
    let dst: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    let mut flags = MOVEFILE_REPLACE_EXISTING;
    if durable {
        flags |= MOVEFILE_WRITE_THROUGH;
    }

    for attempt in 0..8 {
        let ok = unsafe { MoveFileExW(src.as_ptr(), dst.as_ptr(), flags) };
        if ok != 0 {
            // `MoveFileExW` has already moved `temp_path` to `dst`; disarm TempPath drop.
            let _ = temp_path.keep();
            ensure_protected_owner_dacl(&dst)?;
            return Ok(());
        }
        let err = io::Error::last_os_error();
        let is_transient = matches!(
            err.raw_os_error().map(|c| c as u32),
            Some(ERROR_SHARING_VIOLATION | ERROR_ACCESS_DENIED)
        );
        if is_transient && attempt < 7 {
            std::thread::sleep(std::time::Duration::from_millis(10));
            continue;
        }
        return Err(err);
    }
    unreachable!()
}

#[cfg(windows)]
fn ensure_protected_owner_dacl(dst_wide: &[u16]) -> io::Result<()> {
    use windows_sys::Win32::{
        Foundation::{ERROR_SUCCESS, LocalFree},
        Security::{
            Authorization::{
                ConvertStringSecurityDescriptorToSecurityDescriptorW, SetNamedSecurityInfoW,
                SE_FILE_OBJECT,
            },
            GetSecurityDescriptorDacl, DACL_SECURITY_INFORMATION,
            PROTECTED_DACL_SECURITY_INFORMATION,
        },
    };
    let sddl: Vec<u16> = "D:P(A;;FA;;;OW)".encode_utf16().chain([0]).collect();
    let mut descriptor = std::ptr::null_mut();
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            1,
            &mut descriptor,
            std::ptr::null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let mut present = 0;
        let mut defaulted = 0;
        let mut dacl = std::ptr::null_mut();
        let ok = GetSecurityDescriptorDacl(descriptor, &mut present, &mut dacl, &mut defaulted);
        let res = if ok == 0 || present == 0 {
            Err(io::Error::last_os_error())
        } else {
            let status = SetNamedSecurityInfoW(
                dst_wide.as_ptr() as *mut u16,
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                dacl,
                std::ptr::null_mut(),
            );
            if status == ERROR_SUCCESS {
                Ok(())
            } else {
                Err(io::Error::from_raw_os_error(status as i32))
            }
        };
        LocalFree(descriptor);
        res
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    fn read_dacl_sddl(path: &Path) -> io::Result<String> {
        use std::ffi::OsString;
        use std::os::windows::ffi::{OsStrExt, OsStringExt};
        use windows_sys::Win32::{
            Foundation::{ERROR_SUCCESS, LocalFree},
            Security::{
                Authorization::{
                    ConvertSecurityDescriptorToStringSecurityDescriptorW, GetNamedSecurityInfoW,
                    SE_FILE_OBJECT,
                },
                DACL_SECURITY_INFORMATION,
            },
        };
        let wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
        let mut sd = std::ptr::null_mut();
        unsafe {
            let status = GetNamedSecurityInfoW(
                wide.as_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut sd,
            );
            if status != ERROR_SUCCESS {
                return Err(io::Error::from_raw_os_error(status as i32));
            }
            let mut sddl_ptr = std::ptr::null_mut();
            let mut sddl_len = 0;
            let ok = ConvertSecurityDescriptorToStringSecurityDescriptorW(
                sd,
                1,
                DACL_SECURITY_INFORMATION,
                &mut sddl_ptr,
                &mut sddl_len,
            );
            LocalFree(sd);
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            let slice = std::slice::from_raw_parts(sddl_ptr, sddl_len as usize);
            let nul = slice.iter().position(|&c| c == 0).unwrap_or(slice.len());
            let s = OsString::from_wide(&slice[..nul]).to_string_lossy().into_owned();
            LocalFree(sddl_ptr as *mut _);
            Ok(s)
        }
    }

    #[test]
    fn concurrent_readers_see_no_not_found_and_keep_protected_dacl() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("runtime.json");
        replace_durable(&target, br#"{"gen":0}"#).unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let path = target.clone();
            let stop = Arc::clone(&done);
            readers.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match std::fs::read(&path) {
                        Ok(bytes) => {
                            let s = std::str::from_utf8(&bytes).expect("valid utf8");
                            assert!(s.starts_with(r#"{"gen":"#), "partial/corrupt read: {s}");
                        }
                        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                            // Transient sharing/access check while MoveFileExW swaps is allowed to retry,
                            // but NotFound must NEVER happen.
                        }
                        Err(e) => panic!("unexpected reader error: {e:?}"),
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }));
        }

        for i in 1..=60 {
            let payload = format!(r#"{{"gen":{i}}}"#);
            replace_durable(&target, payload.as_bytes()).unwrap();
        }
        done.store(true, Ordering::Relaxed);
        for h in readers {
            h.join().unwrap();
        }

        let sddl = read_dacl_sddl(&target).unwrap();
        assert!(
            sddl == "D:P(A;;FA;;;OW)" || sddl == "D:PAI(A;;FA;;;OW)",
            "unexpected DACL: {sddl}"
        );
    }
}
