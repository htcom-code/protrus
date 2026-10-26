//! Runs the six-cell backend matrix and writes `artifacts/verification/poc-report.{json,md}`.
//!
//! Criteria verdicts and evidence come from the latest recorded report in `docs/verification/`.
//! This runner re-executes each cell's own tests, records when each cell started and finished,
//! and fails a cell whose command fails or whose named tests did not all run. The worker and
//! OCI cells need Docker.
//!
//! ```text
//! cargo run -p protrus-testkit --bin backend-matrix [-- --criteria <report.json>] [--out <dir>]
//! ```
use protrus_testkit::backend_matrix::{
    Backend, BackendMatrixReport, CommandResult, MatrixCell, Provisioning, Verdict,
    expected_cell_verdict,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Command,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

const HOST_COMPOSITION: Step = Step {
    package: "protrus-host",
    test_target: Some("async_host_composition"),
    tests: &[],
};

/// One `cargo test` invocation that runs exactly the named tests, ignored ones included.
#[derive(Clone, Copy)]
struct Step {
    package: &'static str,
    /// Integration test target; `None` runs the library unit tests.
    test_target: Option<&'static str>,
    tests: &'static [&'static str],
}

struct CellPlan {
    backend: Backend,
    provisioning: Provisioning,
    steps: &'static [Step],
}

/// Each test belongs to exactly one cell, so a cell's wall time is its own.
const PLAN: [CellPlan; 6] = [
    CellPlan {
        backend: Backend::Wasm,
        provisioning: Provisioning::Off,
        steps: &[Step {
            tests: &[
                "signed_activation_failure_rolls_back_and_successful_revision_drains_old_target",
                "signed_wasm_provider_update_rebinds_dependent_route_automatically_provisioning_off",
                "async_wasm_status_reports_the_main_runtime_on_rest_and_mcp_provisioning_off",
            ],
            ..HOST_COMPOSITION
        }],
    },
    CellPlan {
        backend: Backend::Wasm,
        provisioning: Provisioning::On,
        steps: &[Step {
            tests: &[
                "signed_scope_is_inert_on_the_wasm_topology",
                "database_grants_reject_unassigned_modules_and_unknown_scopes_and_shutdown_rolls_back",
                "bootstrap_rejects_module_scope_grants_without_a_registered_pool",
                "signed_wasm_provider_update_rebinds_dependent_route_automatically_provisioning_on",
                "async_wasm_status_reports_the_main_runtime_on_rest_and_mcp_provisioning_on",
            ],
            ..HOST_COMPOSITION
        }],
    },
    CellPlan {
        backend: Backend::Worker,
        provisioning: Provisioning::Off,
        steps: &[Step {
            tests: &[
                "signed_worker_deployment_composes_ready_endpoint_into_host_route_and_drains",
                "signed_worker_dependency_update_keeps_old_route_on_failed_consumer",
                "signed_worker_stream_component_reads_registered_host_service",
            ],
            ..HOST_COMPOSITION
        }],
    },
    CellPlan {
        backend: Backend::Worker,
        provisioning: Provisioning::On,
        steps: &[
            Step {
                tests: &["signed_worker_postgres_scope_routes_and_reuses_data_after_host_restart"],
                ..HOST_COMPOSITION
            },
            Step {
                // The scope provisioner is shared by both auto-provisioning backends; its
                // error-redaction test runs once, here.
                package: "protrus-host",
                test_target: None,
                tests: &[
                    "db_scope::postgres_integration_tests::failed_provisioning_does_not_echo_the_role_password",
                ],
            },
        ],
    },
    CellPlan {
        backend: Backend::Oci,
        provisioning: Provisioning::Off,
        steps: &[
            Step {
                package: "protrus-runtime-oci",
                test_target: None,
                tests: &["tests::docker_fixture_completes_control_handshake_and_lifecycle"],
            },
            Step {
                tests: &["signed_oci_provisioning_off_keeps_sticky_route_and_reports_status"],
                ..HOST_COMPOSITION
            },
        ],
    },
    CellPlan {
        backend: Backend::Oci,
        provisioning: Provisioning::On,
        steps: &[Step {
            tests: &["signed_oci_postgres_scope_routes_and_reuses_data_after_host_restart"],
            ..HOST_COMPOSITION
        }],
    },
];

/// Images the OCI cells build: (label, Dockerfile, build context), relative to the workspace root.
const OCI_IMAGES: [(&str, &str, &str); 2] = [
    (
        "worker",
        "poc/worker-container-fixture/Dockerfile.runtime",
        ".",
    ),
    (
        "gateway",
        "poc/worker-container-fixture/Dockerfile",
        "poc/worker-container-fixture",
    ),
];

const FIXTURE_CONTAINER_PREFIXES: [&str; 4] = [
    "protrus-ocidb-",
    "protrus-liboff-",
    "protrus-ocoff-",
    "protrus-pg-",
];

fn main() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut criteria_path = None;
    let mut out_dir = root.join("artifacts/verification");
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match (arg.as_str(), args.next()) {
            ("--criteria", Some(path)) => criteria_path = Some(PathBuf::from(path)),
            ("--out", Some(path)) => out_dir = PathBuf::from(path),
            _ => exit_with("usage: backend-matrix [--criteria <report.json>] [--out <dir>]"),
        }
    }
    let criteria_path = criteria_path.unwrap_or_else(|| latest_recorded_report(&root));
    let recorded = std::fs::read(&criteria_path)
        .map_err(|error| error.to_string())
        .and_then(|bytes| BackendMatrixReport::from_json(&bytes).map_err(|e| e.to_string()))
        .unwrap_or_else(|error| exit_with(&format!("{}: {error}", criteria_path.display())));

    let mut report_commands = vec![run(
        &root,
        "build",
        &["cargo", "test", "--workspace", "--no-run"],
        |output, success| {
            let summary = if success {
                "test targets built".into()
            } else {
                tail(output)
            };
            (success, summary)
        },
    )];
    let build_ok = report_commands[0].result == Verdict::Pass;
    // The OCI tests build their images under per-run tags. Warm the layer cache first so the
    // image build does not land on whichever OCI cell happens to run first.
    for (label, dockerfile, context) in OCI_IMAGES {
        report_commands.push(run(
            &root,
            label,
            &["docker", "build", "-q", "-f", dockerfile, context],
            |output, success| {
                let summary = if success {
                    format!("{label} image layers cached")
                } else {
                    tail(output)
                };
                (success, summary)
            },
        ));
    }

    let mut cells = Vec::new();
    for plan in &PLAN {
        let recorded_cell = recorded
            .cells
            .iter()
            .find(|cell| cell.backend == plan.backend && cell.provisioning == plan.provisioning)
            .unwrap_or_else(|| exit_with("recorded report is missing a matrix cell"));
        let started_at = utc_now();
        let commands: Vec<_> = plan
            .steps
            .iter()
            .map(|step| {
                if build_ok {
                    run_step(&root, step)
                } else {
                    not_run(step, "test targets did not build")
                }
            })
            .collect();
        let mut cell = MatrixCell {
            verdict: Verdict::Skipped,
            source_revision: None,
            started_at_utc: Some(started_at),
            finished_at_utc: Some(utc_now()),
            commands,
            ..recorded_cell.clone()
        };
        if let Some(failed) = cell.commands.iter().find(|c| c.result == Verdict::Fail) {
            cell.reason = Some(format!("cell command failed: {}", failed.summary));
        }
        cell.verdict = expected_cell_verdict(&cell);
        eprintln!(
            "backend-matrix: {:?}/{:?} {:?}",
            cell.backend, cell.provisioning, cell.verdict
        );
        cells.push(cell);
    }

    report_commands.push(cleanup_scan(&root));
    let release_verdict = release_verdict(&cells, &report_commands);
    let report = BackendMatrixReport {
        schema_version: 1,
        source_revision: git_revision(&root),
        recorded_at_utc: utc_now(),
        environment: environment(&root),
        fixture_digest: None,
        fixture_digests: fixture_digests(&root),
        worker_image_digest: std::env::var("PROTRUS_OCI_WORKER_IMAGE")
            .ok()
            .and_then(|tag| {
                capture(
                    &root,
                    &["docker", "image", "inspect", &tag, "--format", "{{.Id}}"],
                )
            }),
        release_reason: Some(release_reason(&cells, &report_commands, &criteria_path)),
        release_verdict: Some(release_verdict),
        validation_timing: None,
        commands: report_commands,
        cells,
    };
    if let Err(error) = report.validate() {
        exit_with(&format!("generated report is invalid: {error}"));
    }
    std::fs::create_dir_all(&out_dir)
        .unwrap_or_else(|error| exit_with(&format!("{}: {error}", out_dir.display())));
    let json = report.to_json().expect("matrix report serializes");
    std::fs::write(out_dir.join("poc-report.json"), json)
        .and_then(|_| std::fs::write(out_dir.join("poc-report.md"), markdown(&report)))
        .unwrap_or_else(|error| exit_with(&format!("{}: {error}", out_dir.display())));
    println!("{}", out_dir.join("poc-report.json").display());
    let ran_clean = report
        .commands
        .iter()
        .chain(report.cells.iter().flat_map(|cell| &cell.commands))
        .all(|command| command.result == Verdict::Pass);
    std::process::exit(if ran_clean { 0 } else { 1 });
}

fn latest_recorded_report(root: &Path) -> PathBuf {
    let mut reports: Vec<_> = std::fs::read_dir(root.join("docs/verification"))
        .unwrap_or_else(|error| exit_with(&format!("docs/verification: {error}")))
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("backend-matrix-") && name.ends_with(".json"))
        })
        .collect();
    // Report names carry an ISO date, so the lexical maximum is the latest.
    reports.sort();
    reports
        .pop()
        .unwrap_or_else(|| exit_with("no recorded backend matrix report in docs/verification"))
}

fn run_step(root: &Path, step: &Step) -> CommandResult {
    let mut argv = vec!["cargo", "test", "-p", step.package];
    match step.test_target {
        Some(target) => argv.extend(["--test", target]),
        None => argv.push("--lib"),
    }
    argv.extend(["--", "--exact", "--include-ignored", "--test-threads=1"]);
    argv.extend(step.tests);
    run(root, step.package, &argv, |output, success| {
        // An `--exact` filter that matches nothing still exits 0, so every named test must have
        // started. Pass/fail comes from the exit status: test output (such as `docker build -q`)
        // can land between `test name ...` and its `ok`, so the result word is not reliable.
        let missing: Vec<_> = step
            .tests
            .iter()
            .filter(|test| !output.contains(&format!("test {test} ... ")))
            .map(|test| test.to_string())
            .collect();
        let ran = step.tests.len() - missing.len();
        let mut summary = format!(
            "{ran}/{} named tests ran; {}",
            step.tests.len(),
            if success {
                "all passed"
            } else {
                "a test failed"
            }
        );
        if !missing.is_empty() {
            summary.push_str(&format!("; did not run: {}", missing.join(", ")));
        }
        (success && missing.is_empty(), summary)
    })
}

fn not_run(step: &Step, reason: &str) -> CommandResult {
    CommandResult {
        command: format!("cargo test -p {} {}", step.package, step.tests.join(" ")),
        result: Verdict::Fail,
        summary: reason.into(),
        started_at_utc: None,
        finished_at_utc: None,
        duration_ms: None,
    }
}

fn cleanup_scan(root: &Path) -> CommandResult {
    run(
        root,
        "cleanup",
        &["docker", "ps", "-a", "--format", "{{.Names}}"],
        |output, success| {
            let leftovers: Vec<_> = output
                .lines()
                .filter(|name| {
                    FIXTURE_CONTAINER_PREFIXES
                        .iter()
                        .any(|p| name.starts_with(p))
                })
                .collect();
            let summary = if !success {
                tail(output)
            } else if leftovers.is_empty() {
                "no fixture containers remained after the matrix run".into()
            } else {
                format!("fixture containers remained: {}", leftovers.join(", "))
            };
            (success && leftovers.is_empty(), summary)
        },
    )
}

/// Runs a command from the workspace root and judges it with `judge(combined output, exit ok)`.
fn run(
    root: &Path,
    label: &str,
    argv: &[&str],
    judge: impl FnOnce(&str, bool) -> (bool, String),
) -> CommandResult {
    eprintln!("backend-matrix: {label}: {}", argv.join(" "));
    let started_at = utc_now();
    let clock = Instant::now();
    let output = Command::new(argv[0])
        .args(&argv[1..])
        .current_dir(root)
        .output();
    let duration_ms = clock.elapsed().as_millis() as u64;
    let finished_at = utc_now();
    let (passed, summary) = match output {
        Ok(output) => {
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            judge(&text, output.status.success())
        }
        Err(error) => (false, format!("{} did not start: {error}", argv[0])),
    };
    CommandResult {
        command: argv.join(" "),
        result: if passed { Verdict::Pass } else { Verdict::Fail },
        summary,
        started_at_utc: Some(started_at),
        finished_at_utc: Some(finished_at),
        duration_ms: Some(duration_ms),
    }
}

fn tail(output: &str) -> String {
    let lines: Vec<_> = output.lines().rev().take(5).collect();
    lines.into_iter().rev().collect::<Vec<_>>().join(" | ")
}

fn release_verdict(cells: &[MatrixCell], commands: &[CommandResult]) -> Verdict {
    if commands
        .iter()
        .any(|command| command.result == Verdict::Fail)
        || cells.iter().any(|cell| cell.verdict == Verdict::Fail)
    {
        Verdict::Fail
    } else if cells.iter().all(|cell| cell.verdict == Verdict::Pass) {
        Verdict::Pass
    } else {
        Verdict::Blocked
    }
}

fn release_reason(cells: &[MatrixCell], commands: &[CommandResult], criteria: &Path) -> String {
    let open: Vec<_> = cells
        .iter()
        .filter(|cell| cell.verdict != Verdict::Pass)
        .map(|cell| {
            format!(
                "{:?}/{:?} {:?}",
                cell.backend, cell.provisioning, cell.verdict
            )
        })
        .collect();
    let failed: Vec<_> = commands
        .iter()
        .filter(|command| command.result == Verdict::Fail)
        .map(|command| command.summary.as_str())
        .collect();
    let criteria = criteria
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut reason = format!("Criteria from {criteria}; every cell re-ran its own tests.");
    if !failed.is_empty() {
        reason.push_str(&format!(" Failed report commands: {}.", failed.join("; ")));
    }
    if open.is_empty() {
        reason.push_str(" All six cells pass.");
    } else {
        reason.push_str(&format!(" Not passing: {}.", open.join(", ")));
    }
    reason
}

fn capture(root: &Path, argv: &[&str]) -> Option<String> {
    let output = Command::new(argv[0])
        .args(&argv[1..])
        .current_dir(root)
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
        .filter(|text| !text.is_empty())
}

fn git_revision(root: &Path) -> String {
    let revision = capture(root, &["git", "rev-parse", "--short", "HEAD"])
        .unwrap_or_else(|| exit_with("git revision is required"));
    let dirty = capture(
        root,
        &["git", "status", "--porcelain", "--untracked-files=no"],
    )
    .is_some();
    if dirty {
        format!("{revision}-dirty")
    } else {
        revision
    }
}

fn environment(root: &Path) -> String {
    let rustc = capture(root, &["rustc", "--version"]).unwrap_or_else(|| "rustc unknown".into());
    let docker = capture(
        root,
        &[
            "docker",
            "version",
            "--format",
            "Docker {{.Server.Version}} {{.Server.Os}}/{{.Server.Arch}}",
        ],
    )
    .unwrap_or_else(|| "Docker unavailable".into());
    format!(
        "{} {}; {rustc}; {docker}",
        std::env::consts::OS,
        std::env::consts::ARCH
    )
}

fn fixture_digests(root: &Path) -> BTreeMap<String, String> {
    [
        (
            "http_abi1",
            "poc/module-component/target/protrus-async-fixture.wasm",
        ),
        (
            "http_stream_abi2",
            "poc/module-component-stream/target/protrus-stream-fixture.wasm",
        ),
    ]
    .into_iter()
    .filter_map(|(name, path)| {
        let bytes = std::fs::read(root.join(path)).ok()?;
        let digest: String = Sha256::digest(&bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        Some((name.to_owned(), format!("sha256:{digest}")))
    })
    .collect()
}

fn utc_now() -> String {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the Unix epoch")
        .as_secs();
    let (days, rem) = ((seconds / 86_400) as i64, seconds % 86_400);
    // Civil-from-days (Howard Hinnant) for the proleptic Gregorian calendar.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

fn markdown(report: &BackendMatrixReport) -> String {
    let mut out = format!(
        "# Backend matrix run — {}\n\n- Revision: `{}`\n- Environment: {}\n- Release verdict: **{:?}**\n- {}\n\n",
        report.recorded_at_utc,
        report.source_revision,
        report.environment,
        report.release_verdict.unwrap_or(Verdict::Skipped),
        report.release_reason.as_deref().unwrap_or_default(),
    );
    out.push_str(
        "| Backend | Provisioning | Verdict | Started (UTC) | Finished (UTC) | Run time |\n",
    );
    out.push_str("| --- | --- | --- | --- | --- | --- |\n");
    for cell in &report.cells {
        let run_ms: u64 = cell.commands.iter().filter_map(|c| c.duration_ms).sum();
        out.push_str(&format!(
            "| {:?} | {:?} | {:?} | {} | {} | {:.1} s |\n",
            cell.backend,
            cell.provisioning,
            cell.verdict,
            cell.started_at_utc.as_deref().unwrap_or("-"),
            cell.finished_at_utc.as_deref().unwrap_or("-"),
            run_ms as f64 / 1_000.0,
        ));
    }
    out.push_str("\n## Commands\n\n");
    let commands = report.commands.iter().map(|c| ("report", c)).chain(
        report
            .cells
            .iter()
            .flat_map(|cell| cell.commands.iter().map(move |c| (cell_label(cell), c))),
    );
    for (scope, command) in commands {
        out.push_str(&format!(
            "- {scope}: `{}` — {:?} — {} ({:.1} s)\n",
            command.command,
            command.result,
            command.summary,
            command.duration_ms.unwrap_or_default() as f64 / 1_000.0,
        ));
    }
    if !report.fixture_digests.is_empty() {
        out.push_str("\n## Fixture digests\n\n");
        for (name, digest) in &report.fixture_digests {
            out.push_str(&format!("- {name}: `{digest}`\n"));
        }
    }
    out
}

fn cell_label(cell: &MatrixCell) -> &'static str {
    match (cell.backend, cell.provisioning) {
        (Backend::Wasm, Provisioning::Off) => "wasm/off",
        (Backend::Wasm, Provisioning::On) => "wasm/on",
        (Backend::Worker, Provisioning::Off) => "worker/off",
        (Backend::Worker, Provisioning::On) => "worker/on",
        (Backend::Oci, Provisioning::Off) => "oci/off",
        (Backend::Oci, Provisioning::On) => "oci/on",
    }
}

fn exit_with(message: &str) -> ! {
    eprintln!("backend-matrix: {message}");
    std::process::exit(2);
}
