//! The Docker runtime with an embedding program's workspace subfolder set:
//! the workspace is mounted read-only with `<workspace>/work` read-write over
//! it, and anything that could make more of it writable is refused. The slot
//! is process-wide, so every test here sets it to the same name.
#![cfg(unix)]

#[path = "support/docker_command.rs"]
mod docker_command;

use docker_command::{docker_args, value_after, values_after, workspace};
use zeroclaw_config::platform::docker_subfolder::{
    limit_writes_to_workspace_subfolder, writable_subfolder,
};

fn limit_writes_to_work() {
    limit_writes_to_workspace_subfolder("work").unwrap();
}

fn refusal(workspace: &std::path::Path) -> String {
    let error = docker_args(workspace).unwrap_err();
    format!("{error:#}")
}

#[test]
fn the_workspace_is_read_only_under_a_read_write_work_folder() {
    limit_writes_to_work();
    let workspace = workspace();
    std::fs::create_dir(workspace.path().join("work")).unwrap();
    let args = docker_args(workspace.path()).unwrap();
    let canonical = workspace.path().canonicalize().unwrap();

    assert_eq!(writable_subfolder(), Some("work"));
    assert_eq!(
        values_after(&args, "--volume"),
        [
            format!("{}:/workspace:ro", canonical.display()),
            format!("{0}/work:/workspace/work:rw", canonical.display()),
        ]
    );
    assert_eq!(value_after(&args, "--workdir"), Some("/workspace"));
}

#[test]
fn a_work_symlink_is_refused_wherever_it_points() {
    limit_writes_to_work();
    let outside = tempfile::tempdir().unwrap();
    [
        outside.path(),
        std::path::Path::new(".."),
        std::path::Path::new("."),
        std::path::Path::new("skills"),
    ]
    .into_iter()
    .for_each(|target| {
        let workspace = workspace();
        std::fs::create_dir(workspace.path().join("skills")).unwrap();
        std::os::unix::fs::symlink(target, workspace.path().join("work")).unwrap();
        let message = refusal(workspace.path());
        assert!(
            message.contains("must be a real folder directly inside the workspace"),
            "symlink to {}: {message}",
            target.display()
        );
    });
}

#[test]
fn a_missing_work_folder_is_refused() {
    limit_writes_to_work();
    let workspace = workspace();
    let work = workspace.path().canonicalize().unwrap().join("work");

    let message = refusal(workspace.path());
    assert!(
        message.contains(&format!(
            "{} cannot be resolved: No such file or directory",
            work.display()
        )),
        "{message}"
    );
}

#[test]
fn a_work_file_is_refused() {
    limit_writes_to_work();
    let workspace = workspace();
    std::fs::write(workspace.path().join("work"), "not a folder").unwrap();

    let message = refusal(workspace.path());
    assert!(message.contains("is not a directory"), "{message}");
}

#[test]
fn a_name_that_is_not_one_folder_is_refused() {
    limit_writes_to_work();
    ["", ".", "..", "a/b", "/work", "work/", "../work"]
        .into_iter()
        .for_each(|name| {
            let error = limit_writes_to_workspace_subfolder(name).unwrap_err();
            assert!(
                error.to_string().contains("must be one folder name"),
                "{name:?}: {error}"
            );
        });
}

#[test]
fn a_second_different_name_is_refused_and_the_same_name_is_accepted() {
    limit_writes_to_work();
    let error = limit_writes_to_workspace_subfolder("other").unwrap_err();

    assert!(error.to_string().contains("already set"), "{error}");
    assert!(limit_writes_to_workspace_subfolder("work").is_ok());
    assert_eq!(writable_subfolder(), Some("work"));
}
