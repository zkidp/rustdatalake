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

fn image(component: &str) -> Result<&'static str> {
    let prefix = format!("{component} = \"");
    let image = LOCK
        .lines()
        .find_map(|line| line.strip_prefix(&prefix)?.split('"').next())
        .with_context(|| format!("missing {component} image in versions.lock"))?;
    ensure!(
        image.contains("@sha256:"),
        "{component} image needs a digest"
    );
    Ok(image)
}

#[test]
#[ignore = "requires Docker Compose and OpenSSL"]
fn it_compose() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let random = Command::new("openssl")
        .args(["rand", "-hex", "86"])
        .output()
        .context("generate ephemeral test credentials with OpenSSL")?;
    ensure!(random.status.success(), "openssl rand failed");
    let random = std::str::from_utf8(&random.stdout)?.trim();
    ensure!(
        random.len() == 172 && random.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid openssl rand output"
    );

    let project = format!("rdl-it-{}", &random[..16]);
    let vars = [
        ("RUSTFS_IMAGE", image("rustfs")?),
        ("POSTGRES_IMAGE", image("postgres")?),
        ("LAKEKEEPER_IMAGE", image("lakekeeper")?),
        ("POSTGRES_USER", "rdl_test"),
        ("POSTGRES_PASSWORD", &random[16..64]),
        ("LAKEKEEPER__PG_ENCRYPTION_KEY", &random[64..112]),
        ("RUSTFS_ACCESS_KEY", &random[112..132]),
        ("RUSTFS_SECRET_KEY", &random[132..172]),
    ];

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
        for (key, value) in vars {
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
            for (key, _) in vars {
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
