//! Explicitly isolated OpenCode V2 launch. No use of the ordinary profile's
//! database, reusable daemon, or legacy auth and session files.
use anyhow::{ensure, Context, Result};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

pub(super) struct Profile {
    root: tempfile::TempDir,
    data: PathBuf,
    database: PathBuf,
}

impl Profile {
    pub(super) fn create(state: &Path) -> Result<Self> {
        let root = tempfile::Builder::new()
            .prefix("opencode-isolated-")
            .tempdir_in(state)?;
        let data = root.path().join("opencode");
        std::fs::create_dir(&data)?;
        let database = data.join("oab-session.db");
        Ok(Self {
            root,
            data,
            database,
        })
    }

    pub(super) fn configure(&self, command: &mut Command) {
        command
            .env("XDG_DATA_HOME", self.root.path())
            .env("XDG_STATE_HOME", self.root.path().join("state"))
            .env("XDG_CACHE_HOME", self.root.path().join("cache"))
            .env("OPENCODE_DATA_DIR", &self.data)
            .env("OPENCODE_DB", &self.database)
            .env_remove("OPENCODE_SERVER_URL");
        // Keep the user's existing config/plugin location. Do not copy a DB,
        // legacy auth, saved sessions, or provider settings into this profile.
    }

    pub(super) async fn verify(
        &self,
        binary: &Path,
        configure: impl Fn(&mut Command) -> Result<()>,
    ) -> Result<()> {
        for (args, expected) in [
            (&["--help"][..], None),
            (&["debug", "paths", "data"][..], Some(self.data.as_path())),
            (&["debug", "paths", "db"][..], Some(self.database.as_path())),
        ] {
            let mut command = Command::new(binary);
            command.args(args);
            configure(&mut command)?;
            self.configure(&mut command);
            let mut command = tokio::process::Command::from(command);
            // These first-party introspection commands do not start the native server or open
            // the database. Bound this check and stop only our own probe on timeout.
            let output =
                tokio::time::timeout(Duration::from_secs(4), command.kill_on_drop(true).output())
                    .await
                    .context("OpenCode compatibility probe timed out")??;
            ensure!(
                output.status.success(),
                "OpenCode V2 launch requires --standalone and readable debug paths"
            );
            let stdout = std::str::from_utf8(&output.stdout)?.trim();
            if let Some(path) = expected {
                ensure!(
                    same_path(Path::new(stdout), path),
                    "OpenCode did not confirm the private data and database paths; launch refused"
                );
            } else {
                ensure!(
                    stdout.contains("--standalone"),
                    "Installed OpenCode does not advertise --standalone"
                );
            }
        }
        ensure!(
            !self.database.exists()
                && !self.data.join("auth.json").exists()
                && !self.data.join("opencode-next.db").exists(),
            "OpenCode's designated isolated data directory is no longer empty; launch refused"
        );
        Ok(())
    }

    pub(super) fn retain(self) -> (PathBuf, PathBuf) {
        (self.root.keep(), self.database)
    }
}

fn normalized(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    // The database must not exist during preflight; its parent must.
    path.canonicalize()
        .ok()
        .or_else(|| Some(path.parent()?.canonicalize().ok()?.join(path.file_name()?)))
}

fn same_path(actual: &Path, expected: &Path) -> bool {
    let (Some(actual), Some(expected)) = (normalized(actual), normalized(expected)) else {
        return false;
    };
    paths_equal(&actual, &expected)
}

#[cfg(windows)]
fn paths_equal(actual: &Path, expected: &Path) -> bool {
    actual
        .to_string_lossy()
        .eq_ignore_ascii_case(&expected.to_string_lossy())
}

#[cfg(not(windows))]
fn paths_equal(actual: &Path, expected: &Path) -> bool {
    actual == expected
}

pub(super) fn database_opened(path: &Path) -> bool {
    // Read only the header of the newly created private file, never a user's
    // default DB or its contents.
    let mut header = [0u8; 16];
    std::fs::File::open(path)
        .and_then(|mut file| file.read_exact(&mut header))
        .is_ok()
        && &header == b"SQLite format 3\0"
}
