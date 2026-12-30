use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

pub fn run_json(
    args: &[String],
    cwd: &Path,
    run_dir: &Path,
    config_home: &Path,
) -> Result<Value, String> {
    let output = run_output(args, cwd, run_dir, config_home)?;
    serde_json::from_slice(&output.stdout).map_err(|err| {
        format!(
            "failed to parse mcphub stdout as JSON: {err}; stdout={}",
            String::from_utf8_lossy(&output.stdout),
        )
    })
}

#[allow(dead_code)]
pub fn run_stdout(
    args: &[String],
    cwd: &Path,
    run_dir: &Path,
    config_home: &Path,
) -> Result<String, String> {
    let output = run_output(args, cwd, run_dir, config_home)?;
    String::from_utf8(output.stdout).map_err(|err| err.to_string())
}

fn run_output(
    args: &[String],
    cwd: &Path,
    run_dir: &Path,
    config_home: &Path,
) -> Result<Output, String> {
    let output = Command::new(mcphub_bin())
        .args(args)
        .env("XDG_RUNTIME_DIR", run_dir)
        .env("XDG_CONFIG_HOME", config_home)
        .current_dir(cwd)
        .output()
        .map_err(|err| err.to_string())?;
    if !output.status.success() {
        return Err(format!(
            "mcphub command failed: status={} stdout={} stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        ));
    }
    Ok(output)
}

fn mcphub_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mcphub")
}
