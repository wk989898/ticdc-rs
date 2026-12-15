use std::{env, path::Path, process::Command, time::SystemTime};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    embed_version_info()?;
    tonic_build::configure().build_server(true).compile_protos(
        &[
            "proto/metapb.proto",
            "proto/keyspacepb.proto",
            "proto/pdpb.proto",
            "proto/google_kms.proto",
            "proto/cdcpb.proto",
            "proto/tikvpb.proto",
            "proto/etcdserverpb.proto",
        ],
        &["proto"],
    )?;
    println!("cargo:rerun-if-changed=proto");
    Ok(())
}

fn embed_version_info() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-env-changed=SOURCE_DATE_EPOCH");
    let build_time: chrono::DateTime<chrono::Utc> = match env::var("SOURCE_DATE_EPOCH") {
        Ok(epoch) => chrono::DateTime::from_timestamp(epoch.parse()?, 0)
            .ok_or("SOURCE_DATE_EPOCH is outside the supported timestamp range")?,
        Err(env::VarError::NotPresent) => SystemTime::now().into(),
        Err(error) => return Err(error.into()),
    };
    println!(
        "cargo:rustc-env=TICDC_RS_UTC_BUILD_TIME={}",
        build_time.format("%Y-%m-%d %H:%M:%S")
    );

    // A source archive can be unpacked inside an unrelated Git repository.
    let dot_git = Path::new(".git");
    let (commit, branch) = if dot_git.exists() {
        if dot_git.is_file() {
            println!("cargo:rerun-if-changed=.git");
        }
        // Git resolves paths relative to the correct checkout, including worktrees.
        if let Some(paths) = git(&[
            "rev-parse",
            "--git-path",
            "HEAD",
            "--git-path",
            "refs/heads",
            "--git-path",
            "packed-refs",
        ]) {
            for path in paths.lines().filter(|path| Path::new(path).exists()) {
                println!("cargo:rerun-if-changed={path}");
            }
        }
        (
            git(&["rev-parse", "--verify", "HEAD"]),
            git(&["rev-parse", "--abbrev-ref", "HEAD"]),
        )
    } else {
        (None, None)
    };
    println!(
        "cargo:rustc-env=TICDC_RS_GIT_COMMIT_HASH={}",
        commit.as_deref().unwrap_or("unknown")
    );
    println!(
        "cargo:rustc-env=TICDC_RS_GIT_BRANCH={}",
        branch.as_deref().unwrap_or("unknown")
    );
    Ok(())
}

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = std::str::from_utf8(&output.stdout).ok()?.trim();
    (!value.is_empty()).then(|| value.to_owned())
}
