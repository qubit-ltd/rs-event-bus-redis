// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Runs the published facade examples against isolated Redis services.

mod support;

use std::env::consts::EXE_SUFFIX;
use std::env::current_exe;
use std::error::Error;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::sync::OnceLock;

use support::redis_server::RedisServer;
use support::sentinel::SentinelServer;

static EXAMPLES_DIR: OnceLock<Result<PathBuf, String>> = OnceLock::new();

fn examples_dir() -> Result<PathBuf, Box<dyn Error>> {
    let result = EXAMPLES_DIR.get_or_init(|| {
        let executable = current_exe().map_err(|error| error.to_string())?;
        let build_dir = executable
            .ancestors()
            .find(|path| path.file_name().is_some_and(|name| name == "build"))
            .ok_or_else(|| "integration test executable has no build directory".to_owned())?;
        let profile_dir = build_dir
            .parent()
            .ok_or_else(|| "Cargo build directory has no profile directory".to_owned())?;
        let target_dir = profile_dir
            .parent()
            .ok_or_else(|| "integration test profile has no target directory".to_owned())?;
        let required = ["sync_orders", "async_orders", "sentinel_orders"];
        let find_examples = || -> Result<PathBuf, String> {
            let candidates = [
                profile_dir.join("examples"),
                build_dir
                    .join(env!("CARGO_PKG_NAME"))
                    .join("debug")
                    .join("examples"),
            ];
            for examples in candidates {
                if required
                    .iter()
                    .all(|name| examples.join(format!("{name}{EXE_SUFFIX}")).is_file())
                {
                    return Ok(examples);
                }
            }
            Err("built facade examples were not found in Cargo's examples directories".to_owned())
        };
        if find_examples().is_err() {
            let status = Command::new("cargo")
                .args([
                    "build",
                    "--locked",
                    "--all-features",
                    "--examples",
                    "--manifest-path",
                    concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"),
                    "--target-dir",
                ])
                .arg(target_dir)
                .status()
                .map_err(|error| format!("failed to build facade examples: {error}"))?;
            if !status.success() {
                return Err(format!("building facade examples exited with {status}"));
            }
        }
        find_examples()
    });
    result.as_ref().cloned().map_err(|error| error.clone().into())
}

/// Confirms both published codec snippets match the helper compiled by every
/// facade example.
#[test]
fn test_bilingual_utf8_codec_snippets_match_compiled_example_source() {
    let source = marked_snippet(
        include_str!("../examples/support/utf8_codec.rs"),
        "// BEGIN DOC UTF8 CODEC\n",
        "// END DOC UTF8 CODEC",
    );
    for (guide_name, guide) in [
        ("English", include_str!("../doc/user_guide.md")),
        ("Chinese", include_str!("../doc/user_guide.zh_CN.md")),
    ] {
        let snippet = marked_snippet(
            guide,
            "<!-- BEGIN DOC UTF8 CODEC -->\n```rust\n",
            "```\n<!-- END DOC UTF8 CODEC -->",
        );
        assert_eq!(
            snippet, source,
            "{guide_name} UTF-8 codec snippet drifted from the compiled helper"
        );
    }
}

/// Returns the exact text between unique snippet markers, panicking if either
/// marker is missing or repeated.
fn marked_snippet<'text>(text: &'text str, start: &str, end: &str) -> &'text str {
    assert_eq!(
        text.matches(start).count(),
        1,
        "snippet must contain exactly one start marker: {start}"
    );
    assert_eq!(
        text.matches(end).count(),
        1,
        "snippet must contain exactly one end marker: {end}"
    );
    let (_, body) = text.split_once(start).expect("start marker was checked");
    let (snippet, _) = body.split_once(end).expect("end marker must follow the start marker");
    snippet
}

#[test]
fn test_standalone_examples_publish_consume_and_close() -> Result<(), Box<dyn Error>> {
    let redis = RedisServer::start()?;
    let target = examples_dir()?;

    for _ in 0..2 {
        let sync = Command::new(target.join(format!("sync_orders{}", EXE_SUFFIX)))
            .arg(redis.url())
            .arg("documentation-sync")
            .output()?;
        assert!(
            sync.status.success(),
            "sync example failed: {}",
            String::from_utf8_lossy(&sync.stderr)
        );
        assert!(String::from_utf8_lossy(&sync.stdout).contains("consumed order event: order-42"));

        let mut asynchronous = Command::new(target.join(format!("async_orders{}", EXE_SUFFIX)))
            .arg(redis.url())
            .arg("documentation-async")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let stdout = asynchronous
            .stdout
            .take()
            .ok_or("async example stdout is unavailable")?;
        let lines = BufReader::new(stdout).lines();
        let mut saw_delivery = false;
        for line in lines {
            let line = line?;
            if line.contains("consumed order event: order-43") {
                saw_delivery = true;
                break;
            }
        }
        assert!(saw_delivery, "async example exited without consuming its event");
        asynchronous
            .stdin
            .take()
            .ok_or("async example stdin is unavailable")?
            .write_all(b"\n")?;
        let result = asynchronous.wait_with_output()?;
        assert!(
            result.status.success(),
            "async example failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
    }

    Ok(())
}

#[test]
fn test_sentinel_example_resolves_and_uses_the_master() -> Result<(), Box<dyn Error>> {
    let sentinel = SentinelServer::start()?;
    let target = examples_dir()?.join(format!("sentinel_orders{}", EXE_SUFFIX));
    for _ in 0..2 {
        let output = Command::new(&target)
            .arg("documentation-sentinel")
            .env("REDIS_SENTINEL_NODES", sentinel.endpoints())
            .env("REDIS_SENTINEL_SERVICE_NAME", "qeventbus")
            .output()?;
        assert!(
            output.status.success(),
            "Sentinel example failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("consumed Sentinel order event: order-44"));
    }
    Ok(())
}
