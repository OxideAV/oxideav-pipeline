//! Local file identity checks and same-directory output staging.

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use oxideav_core::{Error, Result};
use oxideav_source::{FileScope, parse_concat_uri, parse_slice_uri};

use crate::{Dag, DagNode};

#[cfg(not(target_os = "fullrust"))]
use same_file::is_same_file;

// Fullrust implements the Unix metadata API without setting cfg(unix).
#[cfg(target_os = "fullrust")]
fn is_same_file(a: &Path, b: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let a = fs::metadata(a)?;
    let b = fs::metadata(b)?;
    Ok(a.dev() == b.dev() && a.ino() == b.ino())
}

/// Reject outputs that would replace a local input, including file URIs,
/// links and files nested in the bundled slice and concat sources.
pub fn check_output_path(source: &str, output: &Path) -> Result<()> {
    if !output.try_exists()? {
        return Ok(());
    }
    let mut pending = vec![source.to_owned()];
    while let Some(uri) = pending.pop() {
        let scheme = uri.split_once(':').map_or("", |(s, _)| s);
        if scheme.eq_ignore_ascii_case("concat") {
            pending.extend(parse_concat_uri(&uri)?.segments);
        } else if scheme.eq_ignore_ascii_case("slice") {
            pending.push(parse_slice_uri(&uri)?.inner);
        } else if let Ok(path) = FileScope::permissive().resolve(&uri)
            && is_same_file(&path, output)?
        {
            return Err(Error::invalid(format!(
                "output {} aliases input {uri}",
                output.display()
            )));
        }
    }
    Ok(())
}

/// Check a concrete path (including a frame template after expansion)
/// against every source used by this job.
pub fn check_job_output(dag: &Dag, output: &Path) -> Result<()> {
    for node in dag.nodes() {
        match node {
            DagNode::Demuxer { source }
            | DagNode::PacketSource { source }
            | DagNode::FrameSource { source }
            | DagNode::Render3D { source, .. } => check_output_path(source, output)?,
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn check_destination(path: &Path, prior: &[PathBuf]) -> Result<PathBuf> {
    let name = path
        .file_name()
        .ok_or_else(|| Error::invalid("missing output file name"))?;
    let parent = parent_dir(path).canonicalize()?;
    let normalized = parent.join(name);
    let exists = path.try_exists()?;
    if exists && !path.is_file() {
        return Err(Error::invalid(format!(
            "{} is not a regular file",
            path.display()
        )));
    }
    for other in prior {
        if normalized == *other || (exists && other.try_exists()? && is_same_file(path, other)?) {
            return Err(Error::invalid(format!(
                "duplicate output file {}",
                path.display()
            )));
        }
    }
    Ok(normalized)
}

fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// A file written privately next to its destination until the muxer
/// finishes. Dropping the guard removes only the exclusive temporary file.
pub struct StagedOutput {
    pub(crate) target: PathBuf,
    part: tempfile::TempPath,
}

impl StagedOutput {
    /// Create a fresh staging file. Close the returned handle (or the
    /// muxer that owns it) before calling [Self::commit].
    pub fn create(target: &Path) -> Result<(Self, File)> {
        let mut builder = tempfile::Builder::new();
        builder.prefix(".oxideav-").suffix(".oxideav-part");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // Match the usual File::create mode, subject to the umask.
            builder.permissions(fs::Permissions::from_mode(0o666));
        }
        // tempfile's native create and persist backends are unavailable
        // on fullrust. Keep its random naming, retries and drop guard.
        #[cfg(target_os = "fullrust")]
        let stage = builder.make_in(parent_dir(target), |path| File::create_new(path));
        #[cfg(not(target_os = "fullrust"))]
        let stage = builder.tempfile_in(parent_dir(target));
        let file = stage.map_err(|e| {
            Error::Io(std::io::Error::new(
                e.kind(),
                format!("{}: {e}", target.display()),
            ))
        })?;
        match fs::symlink_metadata(target) {
            Ok(meta) if !meta.is_file() => {
                return Err(Error::invalid(format!(
                    "refusing to replace non-regular output {}",
                    target.display()
                )));
            }
            Ok(meta) if meta.permissions().readonly() => {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("{} is read-only", target.display()),
                )));
            }
            Ok(meta) => file.as_file().set_permissions(meta.permissions())?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let (file, part) = file.into_parts();
        Ok((
            Self {
                target: target.to_owned(),
                part,
            },
            file,
        ))
    }

    /// Publish a completed file with one same-directory rename.
    pub fn commit(self) -> Result<()> {
        #[cfg(target_os = "fullrust")]
        let result = {
            let mut part = self.part;
            fs::rename(&part, &self.target).map(|()| part.disable_cleanup(true))
        };
        #[cfg(not(target_os = "fullrust"))]
        let result = self.part.persist(&self.target).map_err(|e| e.error);
        result.map_err(|e| {
            Error::Io(std::io::Error::new(
                e.kind(),
                format!("{}: rename into place: {e}", self.target.display()),
            ))
        })
    }
}
