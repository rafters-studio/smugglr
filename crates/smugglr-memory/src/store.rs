//! Where memory is kept (NFR-SMUGGLR-009): the memory store interface, and
//! its file backend in smugglr's config directory. A browser tab keeps its
//! memory in its own OPFS storage through the same interface.

use std::fs::{self, OpenOptions};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{Error, io_at};

/// Where memory keeps its files, each named by a path of `/`-separated
/// parts.
pub trait Store: std::fmt::Debug + Send + Sync {
    /// The text of the file at `path`; `None` when there is none.
    ///
    /// # Errors
    /// When the file is there and cannot be read.
    fn read(&self, path: &str) -> Result<Option<String>, Error>;

    /// Replaces the file at `path` with `text`. Once it returns the file
    /// holds `text`, and a cut at any moment leaves the old text or the new,
    /// never part of either.
    ///
    /// # Errors
    /// When the file cannot be written; it then holds the old text.
    fn replace(&self, path: &str, text: &str) -> Result<(), Error>;

    /// Adds `text` to the end of the file at `path`, making it when there is
    /// none; kept before it returns.
    ///
    /// # Errors
    /// When the file cannot be written.
    fn append(&self, path: &str, text: &str) -> Result<(), Error>;

    /// Removes the file at `path`; nothing to do when there is none.
    ///
    /// # Errors
    /// When the file is there and cannot be removed.
    fn remove(&self, path: &str) -> Result<(), Error>;

    /// Where the file at `path` is, to name it in an error; the path itself
    /// by default.
    fn locate(&self, path: &str) -> PathBuf {
        PathBuf::from(path)
    }
}

/// Memory's files in a folder on this machine: smugglr's config directory.
#[derive(Debug, Clone)]
pub struct Files {
    root: PathBuf,
}

impl Files {
    /// The files under `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn at(&self, path: &str) -> PathBuf {
        path.split('/')
            .fold(self.root.clone(), |at, part| at.join(part))
    }
}

impl Store for Files {
    fn locate(&self, path: &str) -> PathBuf {
        self.at(path)
    }

    fn read(&self, path: &str) -> Result<Option<String>, Error> {
        let path = self.at(path);
        match fs::read_to_string(&path) {
            Ok(text) => Ok(Some(text)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(Error::Io { path, source }),
        }
    }

    fn replace(&self, path: &str, text: &str) -> Result<(), Error> {
        let path = self.at(path);
        // A file reached through a link is replaced where it is, so the link
        // stays one.
        let path = fs::canonicalize(&path).unwrap_or(path);
        let folder = folder_of(&path);
        fs::create_dir_all(&folder).map_err(io_at(&folder))?;
        // The new file's data reaches the disk before the rename, and the
        // rename before replace returns, so a power cut leaves the old file
        // or the new, never an empty one.
        let old = fs::metadata(&path).ok();
        let (next, mut file) = beside(&path, old.is_some())?;
        let written = file
            .write_all(text.as_bytes())
            .and_then(|()| old.map_or(Ok(()), |old| as_open_as(&file, &old)))
            .and_then(|()| file.sync_all())
            .map_err(io_at(&next))
            .and_then(|()| fs::rename(&next, &path).map_err(io_at(&path)));
        if written.is_err() {
            let _ = fs::remove_file(&next);
        }
        written?;
        sync_folder(&folder).map_err(io_at(&folder))
    }

    fn append(&self, path: &str, text: &str) -> Result<(), Error> {
        let path = self.at(path);
        let folder = folder_of(&path);
        fs::create_dir_all(&folder).map_err(io_at(&folder))?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(io_at(&path))?;
        file.write_all(text.as_bytes()).map_err(io_at(&path))?;
        file.sync_data().map_err(io_at(&path))
    }

    fn remove(&self, path: &str) -> Result<(), Error> {
        let path = self.at(path);
        match fs::remove_file(&path) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => {
                Err(Error::Io { path, source: err })
            }
            _ => Ok(()),
        }
    }
}

fn folder_of(path: &Path) -> PathBuf {
    path.parent().map_or_else(PathBuf::new, Path::to_path_buf)
}

/// A new, empty file beside `path` that no other write uses, whichever
/// process it is in; open to this user alone when `private`.
fn beside(path: &Path, private: bool) -> Result<(PathBuf, fs::File), Error> {
    static WRITES: AtomicUsize = AtomicUsize::new(0);
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if private {
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    }
    #[cfg(not(unix))]
    let _ = private;
    loop {
        let mut next = path.as_os_str().to_owned();
        let write = WRITES.fetch_add(1, Ordering::Relaxed);
        next.push(format!(".{}-{write}.next", std::process::id()));
        let next = PathBuf::from(next);
        match options.open(&next) {
            Ok(file) => return Ok((next, file)),
            // Left by a run that was cut off, with this process's number.
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(source) => return Err(Error::Io { path: next, source }),
        }
    }
}

/// Opens `file` to those the `old` one was open to, and no one else.
#[cfg(unix)]
fn as_open_as(file: &fs::File, old: &fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, fchown};
    let mut mode = old.permissions().mode();
    // Where the group cannot be kept, its permissions would be another
    // group's.
    if file.metadata()?.gid() != old.gid() && fchown(file, None, Some(old.gid())).is_err() {
        mode &= !0o070;
    }
    file.set_permissions(fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn as_open_as(file: &fs::File, old: &fs::Metadata) -> io::Result<()> {
    file.set_permissions(old.permissions())
}

/// Flushes a folder's entries (a rename into it) to disk. Windows cannot
/// open a folder as a file, so there the step is skipped.
#[cfg(unix)]
fn sync_folder(folder: &Path) -> io::Result<()> {
    fs::File::open(folder)?.sync_all()
}

#[cfg(not(unix))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the same signature as the unix build's"
)]
fn sync_folder(_: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, chown, symlink};
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::{Files, Store as _};

    #[test]
    fn replacing_a_linked_file_keeps_the_link_and_its_permissions()
    -> Result<(), Box<dyn std::error::Error>> {
        let folder = std::env::temp_dir().join(format!("smugglr-linked-{}", std::process::id()));
        let _ = fs::remove_dir_all(&folder);
        fs::create_dir_all(folder.join("dotfiles"))?;
        let file = folder.join("dotfiles/config.toml");
        fs::write(&file, "old")?;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600))?;
        symlink(&file, folder.join("config.toml"))?;
        Files::new(&folder).replace("config.toml", "new")?;
        assert!(fs::symlink_metadata(folder.join("config.toml"))?.is_symlink());
        assert_eq!(fs::read_to_string(&file)?, "new");
        assert_eq!(fs::metadata(&file)?.permissions().mode() & 0o777, 0o600);
        fs::remove_dir_all(&folder)?;
        Ok(())
    }

    /// Syncs of different pairs write one config at the same moment: each
    /// write is whole, and none fails for another's.
    #[test]
    fn writes_of_one_file_at_once_do_not_meet() -> Result<(), Box<dyn std::error::Error>> {
        let folder = std::env::temp_dir().join(format!("smugglr-at-once-{}", std::process::id()));
        fs::create_dir_all(&folder)?;
        let texts: Vec<String> = (1..=6)
            .map(|n| format!("{n}\n").repeat(9_000 * n))
            .collect();
        std::thread::scope(|scope| {
            let writers: Vec<_> = texts
                .iter()
                .map(|text| {
                    let files = Files::new(&folder);
                    scope
                        .spawn(move || (0..40).try_for_each(|_| files.replace("config.toml", text)))
                })
                .collect();
            writers.into_iter().try_for_each(|writer| {
                writer
                    .join()
                    .map_err(|_| "a writer panicked")?
                    .map_err(|err| err.to_string())
            })
        })?;
        assert!(texts.contains(&fs::read_to_string(folder.join("config.toml"))?));
        // Nothing but the file is left.
        assert_eq!(fs::read_dir(&folder)?.count(), 1);
        fs::remove_dir_all(&folder)?;
        Ok(())
    }

    /// From the moment it exists, the file a write goes to first is closed
    /// to everyone the old file kept out.
    #[test]
    fn a_file_kept_private_is_never_open_to_others_while_written()
    -> Result<(), Box<dyn std::error::Error>> {
        let folder = std::env::temp_dir().join(format!("smugglr-private-{}", std::process::id()));
        fs::create_dir_all(&folder)?;
        let file = folder.join("config.toml");
        fs::write(&file, "old")?;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600))?;
        let done = AtomicBool::new(false);
        let open = std::thread::scope(|scope| {
            let watch = scope.spawn(|| {
                let mut open = Vec::new();
                while !done.load(Ordering::Relaxed) {
                    for entry in fs::read_dir(&folder).into_iter().flatten().flatten() {
                        if let Ok(held) = entry.metadata()
                            && held.mode() & 0o077 != 0
                        {
                            open.push((entry.file_name(), held.mode()));
                        }
                    }
                }
                open
            });
            let written =
                (0..300).try_for_each(|_| Files::new(&folder).replace("config.toml", "new"));
            done.store(true, Ordering::Relaxed);
            written.map(|()| watch.join())
        })?
        .map_err(|_| "the watcher panicked")?;
        assert!(open.is_empty(), "{open:?}");
        fs::remove_dir_all(&folder)?;
        Ok(())
    }

    /// A file shared with a group stays with that group, not the writer's.
    #[test]
    fn replacing_a_file_keeps_its_group() -> Result<(), Box<dyn std::error::Error>> {
        let folder = std::env::temp_dir().join(format!("smugglr-group-{}", std::process::id()));
        fs::create_dir_all(&folder)?;
        let file = folder.join("config.toml");
        fs::write(&file, "old")?;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o640))?;
        let own = fs::metadata(&file)?.gid();
        // Given to another group this user is in, where there is one; a
        // volume that ignores owners keeps its own.
        let groups = std::process::Command::new("id").arg("-G").output()?.stdout;
        let _ = String::from_utf8(groups)?
            .split_whitespace()
            .filter_map(|group| group.parse().ok())
            .find(|group| *group != own && chown(&file, None, Some(*group)).is_ok());
        let kept = fs::metadata(&file)?.gid();
        Files::new(&folder).replace("config.toml", "new")?;
        let held = fs::metadata(&file)?;
        assert_eq!((held.gid(), held.mode() & 0o777), (kept, 0o640));
        fs::remove_dir_all(&folder)?;
        Ok(())
    }
}
