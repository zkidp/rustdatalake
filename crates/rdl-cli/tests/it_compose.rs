use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
    process::Command,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};

const LOCK: &str = include_str!("../../../versions.lock");
const SERVICES: [&str; 3] = ["rustfs", "postgres", "lakekeeper"];
const STARTUP_LIMIT: Duration = Duration::from_secs(120);

#[test]
#[ignore = "requires Docker Compose"]
fn it_compose() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut vars = rdl_common::generate_credentials()?;
    let project = format!("rdl-it-{}", vars["RUSTFS_ACCESS_KEY"].to_lowercase());
    let versions = rdl_common::VersionsLock::parse(LOCK)?;
    for (key, component) in [
        ("RUSTFS_IMAGE", "rustfs"),
        ("POSTGRES_IMAGE", "postgres"),
        ("LAKEKEEPER_IMAGE", "lakekeeper"),
    ] {
        vars.insert(key.into(), versions.image(component)?.into());
    }

    let directory = std::env::temp_dir().join(&project);
    fs::create_dir(&directory)?;
    let env_path = directory.join(".env");
    let result: Result<()> = (|| {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut env = options.open(&env_path)?;
        for (key, value) in &vars {
            writeln!(env, "{key}={value}")?;
        }
        drop(env);

        let compose = |args: &[&str]| -> Result<String> {
            let mut command = Command::new("docker");
            command
                .current_dir(&repo)
                .args(["compose", "--env-file"])
                .arg(&env_path)
                .args(["-p", &project, "-f", "deploy/compose.yaml"])
                .args(args);
            for key in vars.keys() {
                command.env_remove(key);
            }
            let output = command.output().context("execute Docker Compose")?;
            ensure!(
                output.status.success(),
                "docker compose {args:?} failed with {}",
                output.status
            );
            Ok(String::from_utf8(output.stdout)?)
        };

        let started = Instant::now();
        let startup = compose(&["up", "-d"]).and_then(|_| wait_for_health(started, compose));
        let cleanup = compose(&["down", "-v"]);
        if let Err(error) = &cleanup {
            eprintln!("Compose cleanup failed for {project}: {error}");
        }
        startup?;
        cleanup?;
        Ok(())
    })();
    let remove_env = fs::remove_dir_all(&directory);
    result?;
    remove_env.context("remove temporary test credentials")
}

fn wait_for_health(started: Instant, compose: impl Fn(&[&str]) -> Result<String>) -> Result<()> {
    loop {
        let status = compose(&[
            "ps",
            "--all",
            "--format",
            "{{.Service}} {{.State}} {{.Health}} {{.ExitCode}}",
        ])?;
        let healthy = SERVICES.iter().all(|service| {
            status
                .lines()
                .any(|line| line.starts_with(&format!("{service} running healthy ")))
        });
        let migrated = status.lines().any(|line| {
            line.split_whitespace()
                .eq(["lakekeeper-migrate", "exited", "0"])
        });
        ensure!(
            started.elapsed() <= STARTUP_LIMIT,
            "stack was not healthy within 120 seconds:\n{status}"
        );
        if healthy && migrated {
            println!(
                "Compose services healthy in {:.1}s:\n{status}",
                started.elapsed().as_secs_f64()
            );
            return Ok(());
        }
        thread::sleep(Duration::from_secs(1));
    }
}
