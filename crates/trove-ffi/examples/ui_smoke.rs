//! Native manifest, isolated fixture preparation and offline report verification.
use std::{env, fs, path::Path};
use trove_ui::{smoke, smoke_replay};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let read = |dir: &str, name: &str| fs::read_to_string(Path::new(dir).join(name));
    let output = match args.as_slice() {
        [cmd, run, platform, workspace] if cmd == "plan" => smoke::plan(run, platform, workspace)?,
        [cmd, root, workspace] if cmd == "seed" => {
            trove_ffi::library::smoke::seed_native(root.clone(), workspace.clone()).await?
        }
        [cmd, dir] if cmd == "validate" => {
            smoke::validate(
                &read(dir, "plan.json")?,
                &read(dir, "fixture.json")?,
                &read(dir, "report.json")?,
            )?;
            return Ok(());
        }
        [cmd, dir, launch, workspace, file] if cmd == "correlate" => {
            smoke_replay::correlate(
                &read(dir, "report.json")?,
                launch.parse()?,
                workspace,
                &fs::read(file)?,
            )?;
            return Ok(());
        }
        [cmd, file] if cmd == "replay" => smoke_replay::verify_bundle(&fs::read(file)?)?,
        [cmd, file] if cmd == "action" => smoke_replay::verify_action_tape(&fs::read(file)?)?,
        [cmd, file] if cmd == "environment" => {
            smoke_replay::verify_environment(&fs::read(file)?).await?
        }
        _ => {
            return Err("expected plan RUN PLATFORM WORKSPACE | seed ROOT WORKSPACE | validate DIR | correlate DIR LAUNCH WORKSPACE RECORDING | replay BUNDLE | action TAPE | environment RECORDING".into());
        }
    };
    println!("{output}");
    Ok(())
}
