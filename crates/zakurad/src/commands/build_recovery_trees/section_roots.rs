//! The file that the section roots are written to.

use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use eyre::{eyre, Result, WrapErr};

use zakura_chain::common::TempFile;

/// A place for the section roots that was checked before the build.
pub(super) struct SectionRootsTarget {
    /// The absolute path of the file.
    path: PathBuf,
    /// The permissions of the file that is there, or the ones that a new file gets.
    permissions: fs::Permissions,
}

impl SectionRootsTarget {
    /// Checks that a file can be created at `path`, that nothing but an ordinary file is there now,
    /// and that it is not the `snapshot` file.
    ///
    /// This creates both parent directories if needed. It leaves nothing else behind.
    pub(super) fn check(path: &Path, snapshot: Option<&Path>) -> Result<Self> {
        let ends_with_separator = path.to_string_lossy().ends_with(std::path::is_separator);
        if path.file_name().is_none() || ends_with_separator {
            return Err(eyre!("--section-roots needs a file, not a directory"));
        }
        // A bare file name has an empty parent, which can't be created as a directory.
        let path = std::path::absolute(path).wrap_err("the --section-roots path is invalid")?;

        // Saving a snapshot creates its parent. Until then, a path like missing/../trees.json
        // can look absent even when it names the section roots file.
        for output in [Some(path.as_path()), snapshot].into_iter().flatten() {
            if let Some(parent) = output.parent() {
                fs::create_dir_all(parent)
                    .wrap_err("can't create the --section-roots or snapshot directory")?;
            }
        }
        // Publishing replaces the link itself, even if it points to an ordinary file.
        match fs::symlink_metadata(&path) {
            Ok(found) if found.is_dir() => {
                return Err(eyre!("--section-roots needs a file, not a directory"))
            }
            Ok(found) if !found.is_file() => {
                return Err(eyre!(
                    "--section-roots needs an ordinary file, not a link, a pipe or a device"
                ))
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).wrap_err("can't check the --section-roots file"),
        }

        let (permissions, is_snapshot) =
            probe(&path, snapshot).wrap_err("can't create the --section-roots file")?;
        if is_snapshot {
            return Err(eyre!("--section-roots and --snapshot need different files"));
        }
        Ok(Self { path, permissions })
    }

    /// Writes the section roots.
    pub(super) fn write(self, contents: &[u8]) -> Result<()> {
        publish(&self.path, contents, self.permissions).wrap_err("can't write the section roots")
    }
}

/// Replaces the file at this absolute path in one step, so there is never a partial file or one with
/// other permissions.
fn publish(path: &Path, contents: &[u8], permissions: fs::Permissions) -> io::Result<()> {
    let directory = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    // A build can take hours, so the directory can be gone since the check.
    fs::create_dir_all(directory)?;
    let mut file = TempFile::new_in(directory, ".tmp.")?;
    file.as_file_mut().write_all(contents)?;
    // Only its owner can read a temporary file, but this one is for publishing. The permissions are set
    // on the open file, because `path` could lead to another file by the time that this one is there.
    file.as_file().set_permissions(permissions)?;
    file.as_file().sync_all()?;
    file.persist(path)?;

    #[cfg(unix)]
    fs::File::open(directory)?.sync_all()?;
    Ok(())
}

/// Returns the permissions of the file at this absolute path, and whether it is the `snapshot` file.
/// If there is no file, this creates an empty one for a moment to find out.
fn probe(path: &Path, snapshot: Option<&Path>) -> io::Result<(fs::Permissions, bool)> {
    // The section roots replace an old file, so the directory has to allow a new one in any case.
    if let Some(directory) = path.parent() {
        TempFile::new_in(directory, ".tmp.")?;
    }

    let is_new = match fs::File::create_new(path) {
        Ok(_) => true,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
        Err(error) => return Err(error),
    };
    let found = fs::metadata(path).and_then(|metadata| {
        // There is a file at `path` now, so a snapshot path without a file is another one.
        let is_snapshot = match snapshot.map(|other| is_same_file(path, other)).transpose() {
            Ok(same) => same.unwrap_or(false),
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };
        Ok((metadata.permissions(), is_snapshot))
    });
    if is_new {
        fs::remove_file(path)?;
    }
    found
}

/// Returns whether two paths lead to the same file. Different paths can, because of links, or on a
/// disk that ignores case.
#[cfg(unix)]
fn is_same_file(a: &Path, b: &Path) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    let (a, b) = (fs::metadata(a)?, fs::metadata(b)?);
    Ok((a.dev(), a.ino()) == (b.dev(), b.ino()))
}

/// Returns whether two paths lead to the same file. Different paths can, because of links, or on a
/// disk that ignores case.
#[cfg(not(unix))]
fn is_same_file(a: &Path, b: &Path) -> io::Result<bool> {
    Ok(fs::canonicalize(a)? == fs::canonicalize(b)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_creates_a_directory_that_was_removed_since_the_check() {
        let parent = tempfile::tempdir().expect("disposable directory exists");
        let directory = parent.path().join("roots");
        let path = directory.join("roots.bin");

        let target = SectionRootsTarget::check(&path, None).expect("the path is writable");
        fs::remove_dir(&directory).expect("the check leaves an empty directory");
        target
            .write(b"section roots")
            .expect("the path is writable");

        assert_eq!(fs::read(&path).expect("the file exists"), b"section roots");
    }
}
