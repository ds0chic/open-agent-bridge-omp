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
    temp.persist(path)?;
    Ok(())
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
        Storage::FileSystem::{CreateFileW, CREATE_NEW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_DELETE},
    };
    let path: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    with_owner_attributes(false, |attrs| unsafe {
        let handle = CreateFileW(path.as_ptr(), GENERIC_WRITE, FILE_SHARE_DELETE, attrs, CREATE_NEW, FILE_ATTRIBUTE_NORMAL, std::ptr::null_mut());
        if handle == INVALID_HANDLE_VALUE { Err(io::Error::last_os_error()) } else { Ok(File::from_raw_handle(handle)) }
    })
}
