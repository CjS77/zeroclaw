//! Lets a program that embeds ZeroClaw keep Docker runtime containers from
//! writing to the agent workspace, except in one subfolder.
//!
//! The workspace also holds the files every turn reads as instructions
//! (`AGENTS.md`, `MEMORY.md`). With a subfolder set, a command reads the whole
//! workspace, but every part of it outside that subfolder is a read-only
//! mount.

use anyhow::{Result, bail};
use std::path::{Component, Path, PathBuf};
use std::sync::OnceLock;

/// Where the Docker runtime mounts the workspace inside the container.
const CONTAINER_WORKSPACE: &str = "/workspace";

static WRITABLE_SUBFOLDER: OnceLock<String> = OnceLock::new();

/// Mount the workspace read-only into every Docker runtime container, and only
/// `<workspace>/<name>` read-write, at `/workspace/<name>`, for the rest of
/// this process.
///
/// A program that embeds ZeroClaw calls this once, at start-up. Each command
/// then refuses to start unless `<workspace>/<name>` is a real directory
/// directly inside the workspace, not a symlink.
///
/// # Errors
///
/// Returns an error if `name` is not one normal path component (empty, `.`,
/// `..`, or containing a separator), or if a different name is already set.
pub fn limit_writes_to_workspace_subfolder(name: &str) -> Result<()> {
    if !is_one_normal_component(name) {
        bail!("Docker workspace subfolder must be one folder name, got {name:?}");
    }
    let set = WRITABLE_SUBFOLDER.get_or_init(|| name.to_owned());
    if set != name {
        bail!("Docker workspace subfolder is already set to {set:?}, refusing {name:?}");
    }
    Ok(())
}

/// The one workspace subfolder that Docker runtime containers may write to, if
/// an embedding program set one with [`limit_writes_to_workspace_subfolder`].
pub fn writable_subfolder() -> Option<&'static str> {
    WRITABLE_SUBFOLDER.get().map(String::as_str)
}

fn is_one_normal_component(name: &str) -> bool {
    let mut components = Path::new(name).components();
    let first_is_normal = matches!(components.next(), Some(Component::Normal(_)));
    first_is_normal && components.next().is_none() && !name.contains(['/', '\\'])
}

/// The canonical `workspace`, once its writable subfolder, when one is set, is
/// known to be a real folder directly inside it.
pub(crate) fn check_subfolder(workspace: PathBuf) -> Result<PathBuf> {
    writable_subfolder().map_or(Ok(()), |name| check_real_folder(&workspace, name))?;
    Ok(workspace)
}

/// The `docker run` arguments that mount `workspace`: read-write as a whole,
/// or read-only with the writable subfolder mounted over it when one is set.
/// The workspace comes first, so the subfolder's mount lands on top of it.
pub(crate) fn volume_args(workspace: &Path) -> Vec<String> {
    let volume = |source: &Path, target: &str, mode: &str| {
        [
            "--volume".to_owned(),
            format!("{}:{target}:{mode}", source.display()),
        ]
    };
    match writable_subfolder() {
        None => volume(workspace, CONTAINER_WORKSPACE, "rw").into(),
        Some(name) => [
            volume(workspace, CONTAINER_WORKSPACE, "ro"),
            volume(
                &workspace.join(name),
                &format!("{CONTAINER_WORKSPACE}/{name}"),
                "rw",
            ),
        ]
        .concat(),
    }
}

fn check_real_folder(workspace: &Path, name: &str) -> Result<()> {
    let path = workspace.join(name);
    let resolved = match path.canonicalize() {
        Ok(resolved) => resolved,
        Err(error) => bail!(
            "Docker workspace subfolder {} cannot be resolved: {error}",
            path.display()
        ),
    };
    if !resolved.is_dir() {
        bail!(
            "Docker workspace subfolder {} is not a directory",
            path.display()
        );
    }
    if resolved != path {
        bail!(
            "Docker workspace subfolder {} resolves to {}; it must be a real folder directly inside the workspace {}",
            path.display(),
            resolved.display(),
            workspace.display()
        );
    }
    Ok(())
}
