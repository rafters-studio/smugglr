//! `.github/publish-npm.sh`, which a release runs to publish the npm packages
//! (#738), run in a copy of the files it reads with a stand-in for pnpm.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::tab::package;

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// A copy of the script and the three `package.json` files, and what is on
/// npm there.
struct Release {
    folder: PathBuf,
}

impl Release {
    /// `case` names the copy; `on_npm` are the packages npm has already.
    fn new(case: &str, on_npm: &[&str]) -> Result<Self, String> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let folder = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("publish-{}-{case}", std::process::id()));
        for file in [
            ".github/publish-npm.sh",
            "packages/web/package.json",
            "packages/zustand/package.json",
            "packages/nanostores/package.json",
        ] {
            let to = folder.join(file);
            std::fs::create_dir_all(to.parent().unwrap_or(&folder))
                .and_then(|()| std::fs::copy(repo.join(file), to))
                .map_err(|err| format!("{file}: {err}"))?;
        }
        let on_npm: Vec<String> = on_npm
            .iter()
            .map(|name| format!("{}@{VERSION}\n", package(name)))
            .collect();
        std::fs::write(folder.join("npm"), on_npm.concat()).map_err(|err| err.to_string())?;
        Ok(Self { folder })
    }

    /// Runs the script for `tag`; fails unless it succeeds when `succeeds`,
    /// having tried to publish `tried`, and npm then has `on_npm`.
    fn run(
        &self,
        tag: &str,
        env: &[(&str, &str)],
        succeeds: bool,
        tried: &[&str],
        on_npm: &[&str],
    ) -> Result<(), String> {
        let npm = self.folder.join("npm");
        let calls = self.folder.join("npm.calls");
        std::fs::write(&calls, "").map_err(|err| err.to_string())?;
        let stand_in = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/stand-in");
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path = std::env::join_paths([stand_in].into_iter().chain(std::env::split_paths(&path)))
            .map_err(|err| err.to_string())?;
        let output = Command::new("bash")
            .arg(self.folder.join(".github/publish-npm.sh"))
            .env("PATH", path)
            .env("NPM", &npm)
            .env("GITHUB_REF_NAME", tag)
            .envs(env.iter().copied())
            .output()
            .map_err(|err| format!("failed to start bash: {err}"))?;
        let read = |file: &Path| std::fs::read_to_string(file).map_err(|err| err.to_string());
        let want_calls: Vec<String> = tried
            .iter()
            .map(|name| format!("--dir packages/{name} publish --no-git-checks"))
            .collect();
        let calls = read(&calls)?;
        let publishes: Vec<&str> = calls
            .lines()
            .filter(|call| !call.starts_with("view "))
            .collect();
        let want_npm: Vec<String> = on_npm
            .iter()
            .map(|name| format!("{}@{VERSION}", package(name)))
            .collect();
        let npm = read(&npm)?;
        if output.status.success() == succeeds
            && publishes == want_calls
            && npm.lines().eq(&want_npm)
        {
            Ok(())
        } else {
            Err(format!(
                "{tag}: {}, tried {publishes:?}, on npm {npm:?}:\n{}{}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ))
        }
    }
}

#[test]
fn publish_npm_publishes_each_version_once_and_only_for_its_tag() -> Result<(), String> {
    let all = ["web", "zustand", "nanostores"];
    let tag = format!("v{VERSION}");
    let zustand = format!("@smugglr/zustand@{VERSION}");

    Release::new("wrong-tag", &[])?.run("v0.0.1", &[], false, &[], &[])?;

    let other = Release::new("other-version", &[])?;
    let manifest = other.folder.join("packages/nanostores/package.json");
    let text = std::fs::read_to_string(&manifest).map_err(|err| err.to_string())?;
    std::fs::write(&manifest, text.replace(VERSION, "0.0.1")).map_err(|err| err.to_string())?;
    other.run(&tag, &[], false, &[], &[])?;

    // One that fails does not stop the others, whichever it is.
    let smugglr = format!("smugglr@{VERSION}");
    let first = Release::new("first-fails", &[])?;
    let refused = [("REFUSED", smugglr.as_str())];
    first.run(&tag, &refused, false, &all, &["zustand", "nanostores"])?;
    first.run(&tag, &[], true, &["web"], &["zustand", "nanostores", "web"])?;

    let partial = Release::new("partial", &[])?;
    let refused = [("REFUSED", zustand.as_str())];
    partial.run(&tag, &refused, false, &all, &["web", "nanostores"])?;
    partial.run(
        &tag,
        &[],
        true,
        &["zustand"],
        &["web", "nanostores", "zustand"],
    )?;

    Release::new("all-there", &all)?.run(&tag, &[], true, &[], &all)?;

    // A lookup that fails counts as not published, whether it is or not.
    let failing = [("LOOKUPS_FAIL", "1")];
    Release::new("lookup-fails", &[])?.run(&tag, &failing, true, &all, &all)?;
    Release::new("lookup-fails-all-there", &all)?.run(&tag, &failing, true, &all, &all)
}
