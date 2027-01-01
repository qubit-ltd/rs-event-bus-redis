// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Fail-fast command admission observed while another XADD is pending.
#[cfg(feature = "sync")]
use std::any::TypeId;
use std::sync::Arc;
use std::sync::mpsc::channel;
use std::thread::sleep;
use std::thread::spawn;
use std::time::Duration;
use std::time::Instant;

use futures_lite::future::block_on;
use futures_lite::future::poll_once;
use qubit_event_bus::EventBusConfig;
use qubit_event_bus::model::ProviderOptions;
#[cfg(feature = "sync")]
use qubit_event_bus::model::StartPosition;
#[cfg(feature = "sync")]
use qubit_event_bus::model::SubscriberId;
#[cfg(feature = "sync")]
use qubit_event_bus::model::SubscriptionDurability;
#[cfg(feature = "sync")]
use qubit_event_bus::spi::SpiSubscriptionRequest;
#[cfg(feature = "sync")]
use qubit_event_bus::spi::TopicAddress;
use qubit_event_bus_redis::r#async::AsyncRedisEventBusProvider;
use qubit_event_bus_redis::diagnostics::RedisProviderDiagnostics;
use qubit_event_bus_redis::diagnostics::RedisProviderSnapshot;
#[cfg(feature = "sync")]
use qubit_event_bus_redis::sync::RedisEventBusProvider;
#[cfg(feature = "sync")]
use qubit_id::Id;
use qubit_spi::AsyncServiceProvider;
#[cfg(feature = "sync")]
use qubit_spi::ServiceProvider;

use super::assert_error;
use super::message;
use super::options;
use super::support::blackhole_redis::BlackholeRedis;
use crate::support::redis_server::RedisServer;

/// Records the current highest instance ID before a provider is created.
fn latest_instance_id() -> u64 {
    RedisProviderDiagnostics::snapshots()
        .last()
        .map_or(0, RedisProviderSnapshot::instance_id)
}

/// Finds the provider created for this test even when other tests run
/// concurrently.
fn new_instance_id(previous_id: u64, namespace: &str) -> u64 {
    RedisProviderDiagnostics::snapshots()
        .into_iter()
        .find(|snapshot| snapshot.instance_id() > previous_id && snapshot.namespace() == namespace)
        .expect("this test's provider snapshot")
        .instance_id()
}

/// Reads a still-live provider by its immutable instance ID.
fn snapshot(instance_id: u64) -> RedisProviderSnapshot {
    RedisProviderDiagnostics::snapshots()
        .into_iter()
        .find(|snapshot| snapshot.instance_id() == instance_id)
        .expect("provider remains live")
}

/// Builds one valid durable subscription request for receiver admission.
#[cfg(feature = "sync")]
fn request() -> SpiSubscriptionRequest {
    SpiSubscriptionRequest::new(
        Id::new(1),
        TopicAddress::new("events").expect("topic"),
        SubscriberId::new("diagnostic-receiver").expect("subscriber"),
        None,
        SubscriptionDurability::Durable,
        StartPosition::Earliest,
        ProviderOptions::new(),
        TypeId::of::<Vec<u8>>(),
    )
}

#[cfg(feature = "async")]
#[test]
fn test_async_command_cap_fails_before_second_xadd_and_cancel_releases() {
    let server = BlackholeRedis::start(true, None);
    let mut settings = options(server.url(), 2);
    let namespace = "diagnostics-async-command-cap";
    settings.insert("redis.namespace".into(), namespace.into());
    settings.insert("redis.command_timeout_ms".into(), "2000".into());
    let previous_id = latest_instance_id();
    let bus = block_on(
        AsyncRedisEventBusProvider.create_configured(&EventBusConfig::default().with_provider_options(settings)),
    )
    .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);
    block_on(async {
        let mut first = bus.publish(message());
        assert!(poll_once(&mut first).await.is_none());
        let deadline = Instant::now() + Duration::from_secs(1);
        while server.commands() == 0 && Instant::now() < deadline {
            assert!(poll_once(&mut first).await.is_none());
            sleep(Duration::from_millis(1));
        }
        assert_eq!(server.commands(), 1);
        assert_eq!(snapshot(instance_id).general_in_flight(), 1);
        assert_eq!(snapshot(instance_id).settlement_in_flight(), 0);
        assert_eq!(snapshot(instance_id).connection_attempts(), 1);
        let (sender, receiver) = channel();
        let concurrent = Arc::clone(&bus);
        spawn(move || {
            sender.send(block_on(concurrent.publish(message()))).expect("watchdog");
        });
        let result = receiver
            .recv_timeout(Duration::from_millis(250))
            .expect("cap must fail fast");
        assert_error(result.expect_err("second command rejected"), "resource_limit", true);
        assert_eq!(server.commands(), 1);
        assert_eq!(snapshot(instance_id).command_rejections(), 1);
        assert_eq!(snapshot(instance_id).general_in_flight(), 1);
        drop(first);
        assert_eq!(snapshot(instance_id).general_in_flight(), 0);
        let mut next = bus.publish(message());
        assert!(
            poll_once(&mut next).await.is_none(),
            "cancelled operation releases application permit"
        );
        assert_eq!(snapshot(instance_id).general_in_flight(), 1);
        assert_eq!(
            snapshot(instance_id).connection_attempts(),
            2,
            "cancelled transport generation is retired"
        );
        drop(next);
        assert_eq!(snapshot(instance_id).general_in_flight(), 0);
        assert_eq!(snapshot(instance_id).command_rejections(), 1);
    });
}

#[cfg(feature = "async")]
#[test]
fn test_async_repeated_post_send_cancellation_resource_boundary() {
    let server = BlackholeRedis::start(true, None);
    let mut settings = options(server.url(), 2);
    let namespace = "diagnostics-async-repeated-cancellation";
    settings.insert("redis.namespace".into(), namespace.into());
    // Each cancellation forces a fresh handshake. Allow for scheduling delays
    // both during setup and while the fixture withholds the XADD reply.
    settings.insert("redis.connect_timeout_ms".into(), "10000".into());
    settings.insert("redis.command_timeout_ms".into(), "10000".into());
    let previous_id = latest_instance_id();
    let bus = block_on(
        AsyncRedisEventBusProvider.create_configured(&EventBusConfig::default().with_provider_options(settings)),
    )
    .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);

    block_on(async {
        for expected in [1, 16, 128, 1024] {
            while server.commands() < expected {
                let target = server.commands() + 1;
                let mut operation = bus.publish(message());
                let initial_poll = poll_once(&mut operation).await;
                assert!(
                    initial_poll.is_none(),
                    "publish completed before send: {initial_poll:?}"
                );
                let deadline = Instant::now() + Duration::from_secs(5);
                while server.commands() < target && Instant::now() < deadline {
                    let poll = poll_once(&mut operation).await;
                    assert!(
                        poll.is_none(),
                        "publish completed before fixture observed XADD; commands={}, target={target}, result={poll:?}",
                        server.commands()
                    );
                    sleep(Duration::from_millis(1));
                }
                assert_eq!(
                    server.commands(),
                    target,
                    "each command must reach Redis before drop; connections={}, setup_commands={}",
                    server.connections(),
                    server.setup_commands()
                );
                assert_eq!(snapshot(instance_id).general_in_flight(), 1);
                drop(operation);
                assert_eq!(snapshot(instance_id).general_in_flight(), 0);
                let deadline = Instant::now() + Duration::from_secs(1);
                while server.active_connections() != 0 && Instant::now() < deadline {
                    sleep(Duration::from_millis(1));
                }
                assert_eq!(server.active_connections(), 0, "retired driver closes its socket");
            }
            assert_eq!(server.commands(), expected);
            assert_eq!(
                server.connections(),
                expected,
                "each cancellation retires its transport generation"
            );
            assert_eq!(snapshot(instance_id).connection_attempts(), expected as u64);
            assert_eq!(snapshot(instance_id).general_in_flight(), 0);
        }
    });
    assert_eq!(server.commands(), 1024, "no provider-side XADD replay");
}

#[cfg(feature = "async")]
#[test]
fn test_async_cancelled_old_lease_preserves_replacement_generation() {
    let server = BlackholeRedis::start(true, None);
    let mut settings = options(server.url(), 4);
    let namespace = "diagnostics-async-cancel-generation";
    settings.insert("redis.namespace".into(), namespace.into());
    settings.insert("redis.command_timeout_ms".into(), "2000".into());
    settings.insert("redis.reserved_settlement_commands".into(), "1".into());
    let previous_id = latest_instance_id();
    let bus = block_on(
        AsyncRedisEventBusProvider.create_configured(&EventBusConfig::default().with_provider_options(settings)),
    )
    .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);

    block_on(async {
        let mut first = bus.publish(message());
        assert!(poll_once(&mut first).await.is_none());
        wait_for_commands(&server, 1, &mut first).await;
        let mut second = bus.publish(message());
        let second_poll = poll_once(&mut second).await;
        assert!(
            second_poll.is_none(),
            "second request unexpectedly completed: {second_poll:?}"
        );
        wait_for_commands(&server, 2, &mut second).await;
        assert_eq!(server.connections(), 1, "concurrent leases share generation one");
        assert_eq!(snapshot(instance_id).connection_attempts(), 1);

        drop(first);
        let mut replacement = bus.publish(message());
        assert!(poll_once(&mut replacement).await.is_none());
        wait_for_commands(&server, 3, &mut replacement).await;
        assert_eq!(server.connections(), 2, "cancelled generation is replaced");
        assert_eq!(snapshot(instance_id).connection_attempts(), 2);

        drop(second);
        wait_for_active_connections(&server, 1);
        let mut current = bus.publish(message());
        assert!(poll_once(&mut current).await.is_none());
        wait_for_commands(&server, 4, &mut current).await;
        assert_eq!(server.connections(), 2, "stale lease drop preserves replacement cache");
        assert_eq!(snapshot(instance_id).connection_attempts(), 2);
        assert_eq!(
            server.active_connections(),
            1,
            "only the replacement driver remains live"
        );

        drop(replacement);
        drop(current);
        wait_for_active_connections(&server, 0);
        assert_eq!(snapshot(instance_id).general_in_flight(), 0);
    });
}

#[cfg(feature = "async")]
#[test]
fn test_async_post_send_timeout_retires_transport_generation() {
    let server = BlackholeRedis::start(true, None);
    let mut settings = options(server.url(), 2);
    let namespace = "diagnostics-async-post-send-timeout";
    settings.insert("redis.namespace".into(), namespace.into());
    settings.insert("redis.command_timeout_ms".into(), "100".into());
    let previous_id = latest_instance_id();
    let bus = block_on(
        AsyncRedisEventBusProvider.create_configured(&EventBusConfig::default().with_provider_options(settings)),
    )
    .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);

    for expected in [1, 2] {
        let error = block_on(bus.publish(message())).expect_err("withheld reply times out");
        assert_error(error, "outcome_unknown", false);
        assert_eq!(server.commands(), expected, "timeout must not replay XADD");
        wait_for_active_connections(&server, 0);
        assert_eq!(snapshot(instance_id).general_in_flight(), 0);
        assert_eq!(snapshot(instance_id).connection_attempts(), expected as u64);
    }
}

#[cfg(feature = "async")]
async fn wait_for_commands<F: std::future::Future + Unpin>(
    server: &BlackholeRedis,
    expected: usize,
    operation: &mut F,
) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while server.commands() < expected && Instant::now() < deadline {
        assert!(poll_once(&mut *operation).await.is_none());
        sleep(Duration::from_millis(1));
    }
    assert_eq!(
        server.commands(),
        expected,
        "request reached the blackhole before cancellation"
    );
}

#[cfg(feature = "async")]
fn wait_for_active_connections(server: &BlackholeRedis, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while server.active_connections() != expected && Instant::now() < deadline {
        sleep(Duration::from_millis(1));
    }
    assert_eq!(
        server.active_connections(),
        expected,
        "driver closure is observable at the socket"
    );
}

#[cfg(feature = "sync")]
#[test]
fn test_receiver_limit_counts_one_rejection_and_drop_releases_gauge() {
    let server = RedisServer::start().expect("isolated Redis");
    let namespace = "diagnostics-receiver-limit";
    let mut settings = options(server.url(), 2);
    settings.insert("redis.namespace".into(), namespace.into());
    let previous_id = latest_instance_id();
    let bus = RedisEventBusProvider
        .create_configured(&EventBusConfig::default().with_provider_options(settings))
        .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);

    let receiver = bus.subscribe(request()).expect("first receiver");
    assert_eq!(snapshot(instance_id).active_receivers(), 1);
    assert_eq!(snapshot(instance_id).general_in_flight(), 0);
    let rejection = match bus.subscribe(request()) {
        Ok(_) => panic!("receiver quota is full"),
        Err(error) => error,
    };
    assert_error(rejection, "resource_limit", true);
    assert_eq!(snapshot(instance_id).receiver_rejections(), 1);
    assert_eq!(snapshot(instance_id).active_receivers(), 1);
    drop(receiver);
    assert_eq!(snapshot(instance_id).active_receivers(), 0);
    assert_eq!(snapshot(instance_id).receiver_rejections(), 1);
}

#[cfg(feature = "sync")]
#[test]
fn test_sync_pool_hit_does_not_count_another_connection_attempt() {
    let server = RedisServer::start().expect("isolated Redis");
    let namespace = "diagnostics-sync-pool-hit";
    let mut settings = options(server.url(), 2);
    settings.insert("redis.namespace".into(), namespace.into());
    let previous_id = latest_instance_id();
    let bus = RedisEventBusProvider
        .create_configured(&EventBusConfig::default().with_provider_options(settings))
        .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);
    assert_eq!(snapshot(instance_id).connection_attempts(), 0);

    let _ = bus.publish(message()).expect("first publish opens socket");
    assert_eq!(snapshot(instance_id).connection_attempts(), 1);
    assert_eq!(snapshot(instance_id).connection_failures(), 0);
    let _ = bus.publish(message()).expect("second publish reuses idle socket");
    assert_eq!(snapshot(instance_id).connection_attempts(), 1);
    assert_eq!(snapshot(instance_id).general_in_flight(), 0);
}

#[cfg(feature = "async")]
#[test]
fn test_async_cache_hit_does_not_count_another_connection_attempt() {
    let server = RedisServer::start().expect("isolated Redis");
    let namespace = "diagnostics-async-cache-hit";
    let mut settings = options(server.url(), 2);
    settings.insert("redis.namespace".into(), namespace.into());
    let previous_id = latest_instance_id();
    let bus = block_on(
        AsyncRedisEventBusProvider.create_configured(&EventBusConfig::default().with_provider_options(settings)),
    )
    .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);
    assert_eq!(snapshot(instance_id).connection_attempts(), 0);

    let _ = block_on(bus.publish(message())).expect("first publish opens socket");
    assert_eq!(snapshot(instance_id).connection_attempts(), 1);
    assert_eq!(snapshot(instance_id).connection_failures(), 0);
    let _ = block_on(bus.publish(message())).expect("second publish reuses cached socket");
    assert_eq!(snapshot(instance_id).connection_attempts(), 1);
    assert_eq!(snapshot(instance_id).general_in_flight(), 0);
}

#[cfg(feature = "sync")]
#[test]
fn test_sync_setup_timeout_counts_one_failed_connection_attempt() {
    let server = BlackholeRedis::start(false, None);
    let namespace = "diagnostics-sync-setup-timeout";
    let mut settings = options(server.url(), 2);
    settings.insert("redis.namespace".into(), namespace.into());
    let previous_id = latest_instance_id();
    let bus = RedisEventBusProvider
        .create_configured(&EventBusConfig::default().with_provider_options(settings))
        .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);

    assert_error(bus.publish(message()).expect_err("setup times out"), "transport", true);
    assert_eq!(snapshot(instance_id).connection_attempts(), 1);
    assert_eq!(snapshot(instance_id).connection_failures(), 1);
    assert_eq!(snapshot(instance_id).general_in_flight(), 0);
}

#[cfg(feature = "async")]
#[test]
fn test_async_setup_timeout_counts_one_failed_connection_attempt() {
    let server = BlackholeRedis::start(false, None);
    let namespace = "diagnostics-async-setup-timeout";
    let mut settings = options(server.url(), 2);
    settings.insert("redis.namespace".into(), namespace.into());
    let previous_id = latest_instance_id();
    let bus = block_on(
        AsyncRedisEventBusProvider.create_configured(&EventBusConfig::default().with_provider_options(settings)),
    )
    .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);

    assert_error(
        block_on(bus.publish(message())).expect_err("setup times out"),
        "transport",
        true,
    );
    assert_eq!(snapshot(instance_id).connection_attempts(), 1);
    assert_eq!(snapshot(instance_id).connection_failures(), 1);
    assert_eq!(snapshot(instance_id).general_in_flight(), 0);
}

#[cfg(feature = "async")]
#[test]
fn test_async_shared_setup_failure_releases_each_admission_once() {
    let server = BlackholeRedis::start(false, None);
    let namespace = "diagnostics-async-shared-setup-failure";
    let mut settings = options(server.url(), 16);
    settings.insert("redis.namespace".into(), namespace.into());
    let previous_id = latest_instance_id();
    let bus = block_on(
        AsyncRedisEventBusProvider.create_configured(&EventBusConfig::default().with_provider_options(settings)),
    )
    .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);
    let (first, second) = block_on(async {
        let mut first = bus.publish(message());
        let mut second = bus.publish(message());
        let deadline = Instant::now() + Duration::from_secs(1);
        while server.connections() == 0 && Instant::now() < deadline {
            assert!(poll_once(&mut first).await.is_none());
            sleep(Duration::from_millis(1));
        }
        assert_eq!(server.connections(), 1);
        assert!(poll_once(&mut second).await.is_none());
        futures_lite::future::zip(first, second).await
    });
    assert_error(first.expect_err("first shared setup error"), "transport", true);
    assert_error(second.expect_err("second shared setup error"), "transport", true);
    let snapshot = snapshot(instance_id);
    assert_eq!(snapshot.connection_attempts(), 1);
    assert_eq!(snapshot.connection_failures(), 1);
    assert_eq!(snapshot.general_in_flight(), 0);
    assert_eq!(server.connections(), 1);
    assert_eq!(server.commands(), 0);
}

/// Configures two independent Sentinel nodes whose discovery replies are
/// withheld.
fn two_sentinel_nodes(first: &BlackholeRedis, second: &BlackholeRedis, namespace: &str) -> ProviderOptions {
    let mut settings = options("redis://127.0.0.1:1/", 2);
    settings.insert("redis.namespace".into(), namespace.into());
    let endpoint = |server: &BlackholeRedis| {
        server
            .url()
            .strip_prefix("redis://")
            .expect("fixture URL")
            .trim_end_matches('/')
            .to_owned()
    };
    settings.insert(
        "redis.sentinel.nodes".into(),
        format!("{},{}", endpoint(first), endpoint(second)),
    );
    settings.insert("redis.sentinel.service_name".into(), "master".into());
    settings
}

#[cfg(feature = "sync")]
#[test]
fn test_sync_sentinel_multiple_probes_count_one_provider_open() {
    let first = BlackholeRedis::start(true, None);
    let second = BlackholeRedis::start(true, None);
    let namespace = "diagnostics-sync-sentinel-probes";
    let previous_id = latest_instance_id();
    let bus = RedisEventBusProvider
        .create_configured(
            &EventBusConfig::default().with_provider_options(two_sentinel_nodes(&first, &second, namespace)),
        )
        .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);

    assert_error(
        bus.publish(message()).expect_err("discovery times out"),
        "transport",
        true,
    );
    assert_eq!(first.commands(), 1, "first Sentinel node was probed");
    assert_eq!(second.commands(), 1, "second Sentinel node was probed");
    assert_eq!(snapshot(instance_id).connection_attempts(), 1);
    assert_eq!(snapshot(instance_id).connection_failures(), 1);
}

#[cfg(feature = "async")]
#[test]
fn test_async_sentinel_multiple_probes_count_one_provider_open() {
    let first = BlackholeRedis::start(true, None);
    let second = BlackholeRedis::start(true, None);
    let namespace = "diagnostics-async-sentinel-probes";
    let previous_id = latest_instance_id();
    let bus = block_on(AsyncRedisEventBusProvider.create_configured(
        &EventBusConfig::default().with_provider_options(two_sentinel_nodes(&first, &second, namespace)),
    ))
    .expect("provider");
    let instance_id = new_instance_id(previous_id, namespace);

    assert_error(
        block_on(bus.publish(message())).expect_err("discovery times out"),
        "transport",
        true,
    );
    assert_eq!(first.commands(), 1, "first Sentinel node was probed");
    assert_eq!(second.commands(), 1, "second Sentinel node was probed");
    assert_eq!(snapshot(instance_id).connection_attempts(), 1);
    assert_eq!(snapshot(instance_id).connection_failures(), 1);
}
