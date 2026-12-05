use anyhow::{Context, Result, ensure};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
    time::Instant,
};

fn rdl(root: &Path, cwd: &Path, args: &[&str]) -> Result<Output> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rdl"));
    command
        .current_dir(cwd)
        .arg("--project-dir")
        .arg(root)
        .args(args);
    for key in [
        "RDL_ENV_FILE",
        "RUSTFS_ACCESS_KEY",
        "RUSTFS_SECRET_KEY",
        "RDL_S3_ENDPOINT",
        "RDL_LAKEKEEPER_URL",
        "RDL_WAREHOUSE_S3_ENDPOINT",
        "RDL_WAREHOUSE",
        "RDL_NAMESPACE",
    ] {
        command.env_remove(key);
    }
    let output = command.output()?;
    ensure!(
        output.status.success(),
        "rdl {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output)
}

#[test]
#[ignore = "requires Docker Compose; run under the shared Docker lock"]
fn it_lifecycle() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let credentials = rdl_common::generate_credentials()?;
    let root = std::env::temp_dir().join(format!(
        "rdl-life-{}",
        credentials["RUSTFS_ACCESS_KEY"].to_lowercase()
    ));
    fs::create_dir_all(root.join("deploy"))?;
    fs::copy(
        repo.join("deploy/compose.yaml"),
        root.join("deploy/compose.yaml"),
    )?;
    fs::copy(repo.join("versions.lock"), root.join("versions.lock"))?;
    let verification = (|| -> Result<()> {
        let started = Instant::now();
        let first = rdl(&root, &root, &["up", "--timeout", "120"])?;
        let first = String::from_utf8(first.stdout)?;
        ensure!(
            first.matches("Created").count() == 4,
            "fresh up must create all four resources"
        );
        ensure!(
            first.contains("ENDPOINT") && first.contains("Ready in"),
            "missing endpoints or elapsed time"
        );
        println!(
            "Fresh up in {:.1}s:\n{first}",
            started.elapsed().as_secs_f64()
        );
        let env = fs::read(root.join("deploy/.env"))?;
        let second = rdl(&root, &root, &["up"])?;
        let second = String::from_utf8(second.stdout)?;
        ensure!(
            second.matches("AlreadyExists").count() == 3 && second.contains("Verified"),
            "repeated up must be idempotent"
        );
        ensure!(
            env == fs::read(root.join("deploy/.env"))?,
            "up rewrote credentials"
        );
        println!("Repeated up preserved deploy/.env:\n{second}");
        // No --project-dir: exercise upward discovery from a nested directory.
        let nested = root.join("deploy/subdir");
        fs::create_dir(&nested)?;
        let output = Command::new(env!("CARGO_BIN_EXE_rdl"))
            .current_dir(&nested)
            .args(["init", "--timeout", "30"])
            .env_remove("RDL_ENV_FILE")
            .output()?;
        ensure!(
            output.status.success(),
            "nested init failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        println!("Nested init found project root and deploy/.env");
        let status = String::from_utf8(rdl(&root, &root, &["status"])?.stdout)?;
        for expected in [
            "rustfs\trunning\thealthy",
            "postgres\trunning\thealthy",
            "lakekeeper\trunning\thealthy",
            "Warehouse lake: exists",
            "lake.demo tables: 0",
        ] {
            ensure!(
                status.contains(expected),
                "status missing {expected}: {status}"
            );
        }
        println!("Status:\n{status}");
        let volumes = Command::new("docker")
            .args([
                "volume",
                "ls",
                "--filter",
                &format!(
                    "label=com.docker.compose.project={}",
                    root.file_name().context("project name")?.to_string_lossy()
                ),
                "--format",
                "{{.Name}}",
            ])
            .output()?;
        ensure!(
            volumes.status.success()
                && String::from_utf8_lossy(&volumes.stdout).lines().count() == 2,
            "expected two named project volumes before teardown"
        );
        Ok(())
    })();
    let cleanup = rdl(&root, &root, &["down", "--volumes", "--yes"]);
    let volumes = Command::new("docker")
        .args([
            "volume",
            "ls",
            "--filter",
            &format!(
                "label=com.docker.compose.project={}",
                root.file_name().context("project name")?.to_string_lossy()
            ),
            "--format",
            "{{.Name}}",
        ])
        .output()?;
    let remove = fs::remove_dir_all(&root);
    verification?;
    cleanup?;
    ensure!(
        volumes.status.success() && volumes.stdout.is_empty(),
        "named volumes remained after down"
    );
    remove?;
    println!("rdl down --volumes --yes removed all project volumes");
    Ok(())
}
