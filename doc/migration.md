# Migration to Redis provider 0.7

[简体中文](migration.zh_CN.md) · [User guide](user_guide.md)

## Current compatibility

The current source manifest requires provider ^0.9 and depends on core 0.21 and SPI
0.14.0. A crates.io query on 2026-11-04 found neither provider 0.7.0 nor core
0.21.0, so no published compatibility claim is made for this source pairing.
The provider 0.6 to 0.7 migration below records the API transition; its
historical release pairing used core 0.19.

### Core 0.20 compatibility

These notes describe the core 0.20 API behavior relevant to this migration;
they do not claim a published provider 0.7/core 0.20 registry combination.

Redis cannot report per-destination admission. Use
`AdmissionRequirement::ProviderOrDestinationAccepted` with `publish_checked`;
stricter destination requirements fail before publication with
`CheckedPublishError::UnsupportedVisibility`. Provider acceptance does not
mean that a handler processed the event or that Redis persisted it to disk.
Core stops a subscription after a reported gap by default; choose
`GapPolicy::Continue` only if the application accepts missed events and has a
recovery policy. New stream entries report provider attempt `Some(1)`. For each
pending or claimed recovery delivery, the provider makes one additional
`XPENDING` detail query. It reports `Some(count)` only when the query returns a
single row whose ID matches the delivered entry, whose owner is the current
consumer, and whose count is nonzero and representable. Query failure, missing,
malformed, or mismatched details report `None`; this count is the Redis pending
delivery count, not a count reconstructed by the provider. Existing wire v1
records, streams, groups, and pending entries need no format migration.
Retention settings can still remove unread or pending history and cause gaps.

## TLS is opt-in

TLS support adds configuration but does not change existing deployments: a
`redis://` URL continues to use plaintext, and the default
`redis.sentinel.tls=false` keeps Sentinel connections plaintext. To enable TLS
for standalone Redis or a Sentinel-discovered master, change `redis.url` to
`rediss://`. Sentinel TLS is independent and is enabled with
`redis.sentinel.tls=true`. Optional private CA and mTLS files use
`redis.tls_ca_cert_path`, `redis.tls_client_cert_path`, and
`redis.tls_client_key_path` for the primary endpoint, and
`redis.sentinel.tls_ca_cert_path`, `redis.sentinel.tls_client_cert_path`, and
`redis.sentinel.tls_client_key_path` for Sentinel. See the [user guide](user_guide.md#tls-connections)
for examples. No wire, stream, consumer-group, or SPI
migration is required. TLS verifies the certificate chain and hostname, never
downgrades to plaintext, and does not change delivery or uncertain `XADD`
semantics. PEM files are limited to 1 MiB each; replacing them requires
reconstructing the provider instance to rotate its identity.

## Upgrade from provider 0.6 to 0.7

This section describes the source API transition from provider 0.6 to 0.7.
Historical provider 0.7 release notes used core 0.19; the current source
manifest uses core 0.21, whose registry combination was unavailable on
crates.io on 2026-11-04.
Replace repeated `durability(Durable)`, `start_position(...)`, and optional `consumer_group(...)` setup with `RedisSubscriptionProfile::new(start_position).consumer_group(group).options()` (omit `consumer_group` when not used). The profile requires an explicit `StartPosition` and always starts with durable options; a later `.durability(Ephemeral)` is rejected by the Redis capability check.

New entries returned from `XREADGROUP >` expose `provider_attempt() == Some(1)`. For every pending or `XAUTOCLAIM` recovery delivery, the provider makes one additional `XPENDING` detail query. It reports `Some(count)` only if the query returns exactly one detail row for that entry ID, owned by the current consumer, with a nonzero count representable by the SPI; failed, missing, malformed, or mismatched details report `None`. This exposes Redis's current pending delivery count and does not reconstruct unavailable history. Existing wire v1 records, Redis groups, and settlement behavior remain compatible. Core 0.19 also changes `CodecRegistry::register` to return an error on duplicate payload registration; see the [core migration guide](https://github.com/qubit-ltd/rs-event-bus/blob/main/doc/migration.md).

Upgrade `qubit-event-bus-redis` from 0.5 to 0.6 together with
`qubit-event-bus` 0.18. Update direct dependencies, downstream fixtures, and
lockfiles together; do not mix SPI minor generations. The
[core migration guide](https://github.com/qubit-ltd/rs-event-bus/blob/main/doc/migration.md)
explains the `decode(&EncodedPayload)`, `PublishFailure`, and `PayloadLimits`
API changes. Register migrated codecs with exact metadata validation, or an
explicit documented historical schema allowlist.

## Existing consumer group start position change

This is a breaking behavior change for subscriptions that reuse a consumer
group while requesting `StartPosition::Earliest` or `StartPosition::At(...)`.
Redis keeps the cursor of an existing group and cannot apply the requested
position during `XGROUP CREATE`. The default `redis.existing_group_start=reject`
now returns the non-retryable `existing_group_start_position_ignored` error
instead of silently resuming that cursor. `StartPosition::New` continues to
resume an existing group's stored cursor. To create a group at a new position,
choose a new group name. To deliberately preserve the old behavior and resume
the existing cursor, add the explicit `resume` option:

```rust
use qubit_event_bus::model::{StartPosition, SubscribeOptions};

let options = SubscribeOptions::<String>::builder()
    .start_position(StartPosition::Earliest)
    .provider_option("redis.existing_group_start", "resume")
    .build();
```

`resume` never runs `XGROUP SETID`; it does not move the stored cursor. The
option accepts only `reject` or `resume`, and an unknown `redis.*` key or
invalid value fails before Redis network I/O. Do not retry
`existing_group_start_position_ignored` unchanged: either select a new group
name/start position, or explicitly opt in to `resume`.

## Migrate Redis command admission settings

The short-command budget now defaults to 64 total slots, of which 8 are reserved
for settlement. Dedicated receiver connections use a separate default cap of
256 and do not consume this short-command budget. Configurations that set
`redis.max_concurrent_commands=1` are rejected; there is no legacy behavior
switch. Set the total to at least 2. The omitted reservation defaults to
`min(8, total - 1)`; set `redis.reserved_settlement_commands` explicitly only
when a custom reserve is needed. Command limits remain
local to each created provider instance, so account for multiple instances and
other Redis clients separately.

## Replace scheduling configuration and choose a settlement policy

The old `SyncDeliverySchedulerConfig` / `DeliveryAdmissionConfig` types and their facade setters/getters are removed. Their old execution and queue budgets are not interchangeable with the new ownership budget. Choose all four positive limits deliberately:

```rust,ignore
// Before: qubit-event-bus 0.17 only.
use qubit_event_bus::facade::DeliveryAdmissionConfig;
use qubit_event_bus::facade::EventBusFacadeConfig;
use qubit_event_bus::facade::SyncDeliverySchedulerConfig;

let facade = EventBusFacadeConfig::new()
    .with_sync_delivery_scheduler(SyncDeliverySchedulerConfig::new(4, 256)?)
    .with_delivery_admission(DeliveryAdmissionConfig::new(256)?);
```

After, with core 0.18 (call this function during bus construction and retain the existing codec registry):

```rust
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::time::Duration;

use qubit_event_bus::error::ConfigurationError;
use qubit_event_bus::facade::DeliverySchedulingConfig;
use qubit_event_bus::facade::EventBusFacadeConfig;
use qubit_event_bus::facade::SettlementRetryConfig;

fn facade_config() -> Result<EventBusFacadeConfig, ConfigurationError> {
    let scheduling = DeliverySchedulingConfig::new(
        NonZeroUsize::new(4).expect("positive running limit"),
        NonZeroUsize::new(256).expect("positive owned limit"),
        NonZeroUsize::new(32).expect("positive per-subscription limit"),
        NonZeroUsize::new(256).expect("positive subscription limit"),
    )?;
    let settlement = SettlementRetryConfig::new(
        NonZeroU32::new(5).expect("positive attempt limit"),
        Duration::from_secs(5),
        Duration::from_millis(10),
        Duration::from_secs(1),
    )?;
    Ok(EventBusFacadeConfig::new()
        .with_delivery_scheduling(scheduling)
        .with_settlement_retry(settlement))
}
```

The order is running handlers, globally owned deliveries, owned per subscription, and registered subscriptions. Defaults are 4/256/32/256. Running and per-subscription ownership must not exceed global ownership. Owned deliveries include receive reservations, queued work, handlers, and settlement; async paused sessions remain registered. An old queue capacity of zero no longer means direct handoff: choose owned=running if that fits the intended backpressure, and select positive per-subscription/subscription limits. This is a new capacity model, not an exact queue conversion.

`SettlementRetryConfig` defaults to five attempts including the first, five seconds elapsed, 10 ms initial backoff, and one second maximum backoff. Set one attempt to disable retries. Only `retryable() == Some(true)` retries: `Some(false)` and `None` stop, with `None` classified as `RetryabilityUnknown`. Panic, invalid token, and infrastructure failures also stop. The elapsed budget governs attempts and waits, not forced cancellation of an in-flight call; success after the deadline is still success.

## Migrate diagnostics and recovery

After rollout, collect `RedisProviderDiagnostics::snapshots()` from each running process and label samples with process identity plus `instance_id`, `mode`, and `namespace`. The ID is unique only within one process and a released SPI disappears; counters reset on a new instance or process. General short-command occupancy includes settlements using the general lane, while `settlement_in_flight` is the reserved lane; add them for current short-command use. Snapshot fields are read separately, and provider counters do not replace facade delivery metrics or Redis `XPENDING`. Compare pre-upgrade admission limits with the new rejection counters, then use the [operations guide](user_guide.md#11-operate-groups-and-downstream-notifications) for Redis-side collection and alerts.

`Diagnostic::SettlementFailed.error` is now `Arc<SpiError>` rather than `Box<str>`, and `attempt` is the one-based SPI attempt. A `Diagnostic::SettlementStopped` adds the final `attempts` and `termination`. Update pattern matches to read structured error fields and preserve the source chain rather than classifying formatted strings; include `_` for the non-exhaustive diagnostic enum. `SubscriptionStopReason::Settlement` preserves the same context in `terminal_failure()`. Cleanup cannot replace the first terminal cause.

Use `bus.delivery_metrics()` and `subscription.delivery_metrics().metrics` to distinguish queued work, running handlers, settlement retries, and terminal failures. Close the failed subscription after recording these snapshots, repair the cause, then create a new durable subscription with the same namespace/topic/group. Pending history can be claimed only while retained and eligible under `redis.claim_min_idle_ms`; changing `StartPosition` does not rewind an existing group. If Redis already applied `XACK` but its reply was lost, there may be nothing left to recover.

Graceful shutdown can return `Err(ShutdownError::TimedOut)` as well as a report. A two-call bounded policy must handle the first timeout before trying again and pass unfinished work to an external supervisor after the second; see the [user guide](user_guide.md). It must not use `Immediate` as timeout rescue. Bounded caller waiting does not guarantee non-cooperative work or the process exits.


Wire version 1 remains supported. Test retained stream data before rollout;
a Rust API upgrade does not require deleting streams or consumer groups.
Malformed in-limit version 1 records keep the existing quarantine-and-ack path;
a valid unsupported version remains pending for a compatible consumer.

New positive provider options default to `redis.max_wire_bytes=8388608`,
`redis.max_payload_bytes=1048576`, and `redis.max_headers_bytes=65536`.
The facade separately defaults to 1 MiB publish and receive encoded limits.
Choose both sets deliberately. Payload is checked before publication copying,
headers/wire serialization is capped before `XADD`, and received wire bytes are
checked before string copying and bounded field decoding. Limits do not cap
the Redis client's initial RESP allocation or total process memory.

A received wire, payload, or headers overflow returns `receive_limit_exceeded`
and stops the facade subscription. It preserves the source PEL entry without
`XACK`, `XDEL`, or quarantine. Inspect `terminal_failure()`, correct the limit
or codec, and create a new durable subscription in the same group. Confirm
recovery with `XPENDING`; do not clear pending data to silence errors.

SPI publication failures now declare `PublishEffect`. Connection opening
before submission and explicit server refusal are `NotAccepted`; disconnect,
timeout, or response conversion failure after query starts is
`MayHaveBeenAccepted`. Default `DuplicateRiskPolicy::Forbid` prevents automatic
resubmission of uncertain admission, even through a custom retry rule.
`AllowDuplicates` only enables the existing policy to consider retry. Earlier
uncertainty remains in a final failure and in a later successful receipt's
`duplicate_possible()`. RetryPolicy budgets are soft, not universal in-flight
command deadlines. Cancellation of a started publish may leave a record in
Redis; preserve its EventId and reconcile business effects.

Redis does not deduplicate by EventId, and accepted `XADD` does not prove fsync
or handler completion. Facade dead-letter forwarding and source `XACK` are
separate operations, so consumers must handle duplicate logical dead-letters.
Run provider feature-matrix, conformance, bounded-decoder, lost-reply, and durable
recovery tests against the configured Redis version before deployment.


## Settlement owner check

Accept and Reject now use one atomic `EVAL` that checks the exact pending entry with `XPENDING` and calls `XACK` only while this consumer is still its owner. ACLs that previously allowed only `XACK` must also allow `EVAL` and script-internal `XPENDING` on the source stream. There is no direct `XACK` fallback. A denied command remains a sanitized, non-retryable `authentication` error and leaves the PEL entry pending.

If an old token receives `settlement_ownership_changed`, stop or close that subscription and resume the same namespace/topic/group with a new receiver. The current PEL owner can then retry or settle the entry. After an unknown result, retry only the original Accept or Reject: an empty PEL is idempotent completion, while a PEL now owned by another consumer returns the ownership error. This check protects Redis acknowledgement state only; it does not fence external side effects from an old handler that is still running.

## Lossy stream retention

Redis streams are not trimmed by default. Before changing retention, inventory every group with `XINFO GROUPS <stream-key>`, check each PEL with `XPENDING <stream-key> <group>`, confirm unread positions, future replay needs and audit deadlines, and inspect source/quarantine `XLEN` separately. Derive the exact keys with `naming::stream_key`, `naming::group_name` and `naming::poison_key`. Keep unlimited retention while any item is unconfirmed. Only if the application explicitly accepts historical loss, configure both `redis.stream_maxlen_approx=<positive integer>` and `redis.allow_lossy_retention=true`. Approximate `XADD MAXLEN ~` may remove unread or pending payloads; a missed unread record need not produce a Gap. Recheck the groups and quarantine after rollout; archive or remove quarantined evidence only under the business and audit policy. An accepted `XADD` is not an fsync or replication guarantee. See the [manual checklist](user_guide.md#decide-retention-manually).
