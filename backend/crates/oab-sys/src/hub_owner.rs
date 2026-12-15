//! Process-lifetime ownership of a Hub database. The lock file is never
//! removed, so a contender cannot lock a different inode during handoff.
use std::{
    ffi::OsString,
    fs::{self, File, TryLockError},
    io,
    path::{Path, PathBuf},
};

pub fn canonical_db(path: &Path) -> io::Result<PathBuf> {
    match fs::symlink_metadata(path) {
        Ok(_) => {
            let path = fs::canonicalize(path)?;
            if !fs::metadata(&path)?.is_file() {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "Hub database is not a file"));
            }
            Ok(path)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            fs::create_dir_all(parent)?;
            Ok(fs::canonicalize(parent)?.join(name))
        }
        Err(e) => Err(e),
    }
}

pub fn beside_db(db: &Path, suffix: &str) -> io::Result<PathBuf> {
    let mut name = OsString::from(db.file_name().ok_or(io::ErrorKind::InvalidInput)?);
    name.push(suffix);
    Ok(db.with_file_name(name))
}

pub fn try_lease(path: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "another OAB process owns this lease",
        )),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

pub fn writer_lease(db: &Path) -> io::Result<File> {
    try_lease(&beside_db(db, ".oab-owner.lock")?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_alias_uses_same_lease_and_release_allows_next_owner() {
        let tmp = tempfile::tempdir().unwrap();
        let db = canonical_db(&tmp.path().join("hub.sqlite")).unwrap();
        let alias = canonical_db(&tmp.path().join(".").join("hub.sqlite")).unwrap();
        assert_eq!(db, alias);

        let first = writer_lease(&db).unwrap();
        assert_eq!(writer_lease(&alias).unwrap_err().kind(), io::ErrorKind::WouldBlock);
        drop(first);
        assert!(writer_lease(&alias).is_ok());
        assert!(beside_db(&db, ".oab-owner.lock").unwrap().exists());
        assert!(!db.exists(), "checking the lease must not open or initialize SQLite");
    }
}
