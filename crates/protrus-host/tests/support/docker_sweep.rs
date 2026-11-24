//! Keeps the Docker tests from piling up images, networks and containers on the developer's
//! machine. Each test's own `Drop` guard removes what it made, but a test that is killed or
//! times out never runs it; the next run sweeps those leftovers here.

use std::process::Command;

/// The label every fixture image carries, so superseded builds can be pruned without touching
/// anything else on the machine.
pub const IMAGE_LABEL: &str = "protrus.test=fixture";

/// Network name prefixes the tests create, each followed by the owning test process id.
const NETWORK_PREFIXES: &[&str] = &["protrus-scenario-psc-", "protrus-db-", "protrus-egress-"];

/// Tags older test runs used, one per process (`protrus-runtime-worker:scenario-<pid>`,
/// `protrus-runtime-worker:<pid>-<millis>`).
const LEGACY_REPOSITORIES: &[&str] = &["protrus-runtime-worker", "protrus-runtime-gateway"];

fn docker(args: &[&str]) -> Option<String> {
    let output = Command::new("docker").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The process id a test resource name starts with (`<pid>-...` or `scenario-<pid>`).
fn owner_pid(rest: &str) -> Option<u32> {
    let rest = rest.strip_prefix("scenario-").unwrap_or(rest);
    rest.split('-').next()?.parse().ok()
}

fn process_alive(pid: u32) -> bool {
    pid == std::process::id()
        || Command::new("kill")
            .args(["-0", &pid.to_string()])
            .output()
            .map(|output| output.status.success())
            .unwrap_or(true)
}

/// Removes the networks (and the containers still attached to them) and the per-run image tags
/// left by test processes that are no longer running.
pub fn sweep_dead_runs() {
    let Some(networks) = docker(&["network", "ls", "--format", "{{.Name}}"]) else {
        return;
    };
    for network in networks.lines() {
        let Some(rest) = NETWORK_PREFIXES
            .iter()
            .find_map(|prefix| network.strip_prefix(prefix))
        else {
            continue;
        };
        if owner_pid(rest).is_none_or(process_alive) {
            continue;
        }
        if let Some(attached) = docker(&[
            "network",
            "inspect",
            "--format",
            "{{range .Containers}}{{.Name}} {{end}}",
            network,
        ]) {
            let names: Vec<&str> = attached.split_whitespace().collect();
            if !names.is_empty() {
                let mut args = vec!["rm", "-f"];
                args.extend(names);
                let _ = docker(&args);
            }
        }
        let _ = docker(&["network", "rm", network]);
    }
    if let Some(images) = docker(&["images", "--format", "{{.Repository}}:{{.Tag}}"]) {
        for image in images.lines() {
            let Some((repository, tag)) = image.split_once(':') else {
                continue;
            };
            if LEGACY_REPOSITORIES.contains(&repository)
                && owner_pid(tag).is_some_and(|pid| !process_alive(pid))
            {
                let _ = docker(&["rmi", image]);
            }
        }
    }
}

/// Builds `tag` from `dockerfile` with the fixture label, then prunes the labelled images the
/// rebuild left untagged. Returns whether the build succeeded.
pub fn build_fixture_image(tag: &str, dockerfile: &std::path::Path, context: &std::path::Path) -> bool {
    let status = Command::new("docker")
        .args(["build", "-q", "--label", IMAGE_LABEL, "-t", tag, "-f"])
        .arg(dockerfile)
        .arg(context)
        .status()
        .expect("run docker build");
    if status.success() {
        let _ = docker(&[
            "image",
            "prune",
            "-f",
            "--filter",
            &format!("label={IMAGE_LABEL}"),
        ]);
    }
    status.success()
}
