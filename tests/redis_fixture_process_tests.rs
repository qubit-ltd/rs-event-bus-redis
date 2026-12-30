// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Isolates local Redis process checks so SIGCHLD cannot interrupt other
//! suites' timed socket reads.

#![cfg(unix)]

mod support;

use std::error::Error;

use support::redis_server::local_process_checks;

#[test]
fn test_local_fallback_diagnostic_preserves_requested_image_tag() {
    local_process_checks::check_fallback_diagnostic_preserves_requested_image_tag();
}

#[test]
fn test_local_fixture_version_failure_reaps_owned_process() -> Result<(), Box<dyn Error>> {
    local_process_checks::check_version_failure_reaps_owned_process()
}

#[test]
fn test_local_fixture_does_not_claim_another_process_on_occupied_port() -> Result<(), Box<dyn Error>> {
    local_process_checks::check_does_not_claim_another_process_on_occupied_port()
}
