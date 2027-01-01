// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Isolated Redis master, replica, and three Sentinel nodes with owned
//! containers.

use std::error::Error;
use std::fs;
use std::net::TcpListener;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::thread::sleep;
use std::time::Duration;
use std::time::Instant;

use redis::Client;
use redis::cmd;
use redis::streams::StreamInfoGroupsReply;
use redis::streams::StreamPendingCountReply;
use tempfile::TempDir;
use testcontainers::core::Mount;

use super::testcontainers_support::ContainerStartError;
use super::testcontainers_support::RedisContainer;
use super::testcontainers_support::start_sentinel_network;
use super::testcontainers_support::start_sentinel_peer;

/// Owns the Redis and Sentinel containers used by a failover test.
pub struct SentinelServer {
    containers: Vec<RedisContainer>,
    network: Option<RedisContainer>,
    children: Vec<Child>,
    directories: Vec<TempDir>,
    sentinel_ports: Vec<u16>,
    master_port: u16,
    replica_port: u16,
}

impl SentinelServer {
    /// Starts an isolated master, replica, and three Sentinel nodes.
    ///
    /// Returns the ready isolated fixture. Performs blocking
    /// Docker/Redis/filesystem IO; returns port, temporary-directory,
    /// configuration-write, container-start, output-decoding, or readiness
    /// errors. Owned partial state is cleaned on failure.
    pub fn start() -> Result<Self, Box<dyn Error>> {
        // free_port closes its listener before Redis binds; serialize fixture
        // creation so concurrent Sentinel fixtures cannot select the same port.
        let _guard = super::SENTINEL_FIXTURE_START_LOCK
            .lock()
            .map_err(|_| "Sentinel fixture start lock is poisoned")?;
        let mut docker_result = Self::start_docker();
        for _ in 1..10 {
            let retryable = docker_result
                .as_ref()
                .err()
                .is_some_and(|error| is_port_allocation_conflict(&error.to_string()));
            if !retryable {
                break;
            }
            docker_result = Self::start_docker();
        }
        match docker_result {
            Ok(server) => Ok(server),
            Err(error)
                if matches!(
                    error.downcast_ref::<ContainerStartError>(),
                    Some(ContainerStartError::Unavailable { .. })
                ) =>
            {
                Self::start_local().map_err(|local_error| {
                    format!("{error}; local Redis Sentinel fallback failed: {local_error}").into()
                })
            }
            Err(error) => Err(error),
        }
    }

    fn start_docker() -> Result<Self, Box<dyn Error>> {
        let (network, [master_port, replica_port, first, second, third]) = start_sentinel_network()?;
        let mut server = Self {
            containers: Vec::new(),
            network: Some(network),
            children: Vec::new(),
            directories: Vec::new(),
            sentinel_ports: Vec::new(),
            master_port,
            replica_port,
        };
        let data_dir = TempDir::new()?;
        server.start_container(
            [
                "redis-server",
                "--port",
                &server.master_port.to_string(),
                "--bind",
                "0.0.0.0",
                "--dir",
                "/data",
                "--appendonly",
                "yes",
            ],
            &[Mount::bind_mount(data_dir.path().display().to_string(), "/data")],
        )?;
        server.directories.push(data_dir);

        let replica_dir = TempDir::new()?;
        server.start_container(
            [
                "redis-server",
                "--port",
                &replica_port.to_string(),
                "--bind",
                "0.0.0.0",
                "--dir",
                "/data",
                "--replicaof",
                "127.0.0.1",
                &server.master_port.to_string(),
            ],
            &[Mount::bind_mount(replica_dir.path().display().to_string(), "/data")],
        )?;
        server.directories.push(replica_dir);

        for port in [first, second, third] {
            let directory = TempDir::new()?;
            // Peers share loopback, and Docker forwards host connections to
            // the bridge interface on the same ports.
            let config = format!(
                "port {port}\nbind 0.0.0.0\ndir /data\nsentinel monitor qeventbus 127.0.0.1 {} 2\nsentinel down-after-milliseconds qeventbus 2000\nsentinel failover-timeout qeventbus 10000\nsentinel parallel-syncs qeventbus 1\n",
                server.master_port,
            );
            fs::write(directory.path().join("sentinel.conf"), config)?;
            server.start_container(
                ["redis-server", "/data/sentinel.conf", "--sentinel"],
                &[Mount::bind_mount(directory.path().display().to_string(), "/data")],
            )?;
            server.directories.push(directory);
            server.sentinel_ports.push(port);
        }
        server.wait_for_quorum()?;
        Ok(server)
    }

    /// Starts one Docker peer, allowing fallback only before any peer
    /// has been created successfully.
    fn start_container<const N: usize>(&mut self, command: [&str; N], mounts: &[Mount]) -> Result<(), Box<dyn Error>> {
        let network = self.network.as_ref().ok_or("missing Sentinel Docker network")?;
        let container = start_sentinel_peer(network, command, mounts).map_err(|error| match error {
            ContainerStartError::Unavailable {
                image_tag,
                source,
                container_name,
                cleanup_error,
            } if !self.containers.is_empty() => ContainerStartError::Fixture {
                image_tag,
                source,
                container_name,
                cleanup_error,
            },
            error => error,
        })?;
        self.containers.push(container);
        Ok(())
    }

    /// Collects diagnostics from owned containers or local Redis log files.
    fn logs(&self) -> String {
        if self.containers.is_empty() {
            return self
                .directories
                .iter()
                .filter_map(|directory| fs::read_to_string(directory.path().join("redis.log")).ok())
                .collect::<Vec<_>>()
                .join("\n");
        }
        self.containers
            .iter()
            .flat_map(|container| [container.stdout_to_vec(), container.stderr_to_vec()])
            .filter_map(Result::ok)
            .map(|log| String::from_utf8_lossy(&log).into_owned())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn start_local() -> Result<Self, Box<dyn Error>> {
        let mut server = Self {
            containers: Vec::new(),
            network: None,
            children: Vec::new(),
            directories: Vec::new(),
            sentinel_ports: Vec::new(),
            master_port: free_port()?,
            replica_port: free_port()?,
        };
        let master_dir = TempDir::new()?;
        server.children.push(start_local_redis([
            "--port",
            &server.master_port.to_string(),
            "--bind",
            "127.0.0.1",
            "--dir",
            master_dir.path().to_str().ok_or("invalid temporary path")?,
            "--appendonly",
            "yes",
            "--logfile",
            master_dir
                .path()
                .join("redis.log")
                .to_str()
                .ok_or("invalid temporary path")?,
        ])?);
        server.directories.push(master_dir);

        let replica_dir = TempDir::new()?;
        server.children.push(start_local_redis([
            "--port",
            &server.replica_port.to_string(),
            "--bind",
            "127.0.0.1",
            "--dir",
            replica_dir.path().to_str().ok_or("invalid temporary path")?,
            "--replicaof",
            "127.0.0.1",
            &server.master_port.to_string(),
            "--logfile",
            replica_dir
                .path()
                .join("redis.log")
                .to_str()
                .ok_or("invalid temporary path")?,
        ])?);
        server.directories.push(replica_dir);

        for _ in 0..3 {
            let port = free_port()?;
            let directory = TempDir::new()?;
            let config = format!(
                "port {port}\nbind 127.0.0.1\ndir {}\nsentinel monitor qeventbus 127.0.0.1 {} 2\nsentinel down-after-milliseconds qeventbus 2000\nsentinel failover-timeout qeventbus 10000\nsentinel parallel-syncs qeventbus 1\n",
                directory.path().display(),
                server.master_port,
            );
            let config_path = directory.path().join("sentinel.conf");
            fs::write(&config_path, config)?;
            let child = Command::new("redis-server")
                .arg(config_path)
                .arg("--sentinel")
                .arg("--daemonize")
                .arg("no")
                .arg("--logfile")
                .arg(directory.path().join("redis.log"))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?;
            server.children.push(child);
            server.directories.push(directory);
            server.sentinel_ports.push(port);
        }
        server.wait_for_quorum()?;
        Ok(server)
    }

    /// Returns allocated comma-separated local Sentinel endpoints for provider
    /// options.
    #[must_use]
    pub fn endpoints(&self) -> String {
        self.sentinel_ports
            .iter()
            .map(|port| format!("127.0.0.1:{port}"))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Queries the first Sentinel and returns its reported master TCP port.
    ///
    /// Performs blocking Redis IO and returns client, connection, or
    /// reply-decoding errors.
    pub fn master_port(&self) -> Result<u16, Box<dyn Error>> {
        master_port_from(self.sentinel_ports[0])
    }

    /// Returns the original replica's local TCP port without performing IO.
    #[must_use]
    #[inline]
    pub fn replica_port(&self) -> u16 {
        self.replica_port
    }

    /// Reads the group cursor and sole pending ID/owner on node `port`.
    ///
    /// `stream` and `group` are actual Redis names. Returns the stream ID and
    /// owner. Performs blocking Redis IO; returns connection, command, or
    /// missing-group errors. Panics unless the sole pending ID exactly
    /// equals the group delivery cursor.
    pub fn pending_identity(&self, port: u16, stream: &str, group: &str) -> Result<(String, String), Box<dyn Error>> {
        let (cursor, pending) = group_state(port, stream, group)?;
        assert_eq!(
            pending.ids.len(),
            1,
            "the delivered record must be the sole pending entry"
        );
        let entry = pending.ids.into_iter().next().ok_or("missing pending entry")?;
        assert_eq!(cursor, entry.id, "group cursor must identify the pending delivery");
        eprintln!(
            "R13 node={port} cursor={cursor} pending={} owner={}",
            entry.id, entry.consumer
        );
        Ok((entry.id, entry.consumer))
    }

    /// Polls node `port` until `stream`/`group` has the exact expected
    /// delivery.
    ///
    /// Success requires cursor/PEL ID `expected_id` and owner `expected_owner`.
    /// Performs blocking Redis reads and brief sleeps; returns an error with
    /// the last observed state when the 15-second polling deadline is
    /// reached. Direct replica reads prove provider writes that WAIT on a
    /// new observer connection cannot fence.
    pub fn wait_for_pending(
        &self,
        port: u16,
        stream: &str,
        group: &str,
        expected_id: &str,
        expected_owner: &str,
    ) -> Result<(), Box<dyn Error>> {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let state = group_state(port, stream, group);
            if let Ok((cursor, pending)) = &state
                && cursor == expected_id
                && let [entry] = pending.ids.as_slice()
                && entry.id == expected_id
                && entry.consumer == expected_owner
            {
                eprintln!(
                    "R13 replicated node={port} cursor={cursor} pending={} owner={}",
                    entry.id, entry.consumer
                );
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "node {port} did not replicate cursor={expected_id}, pending owner={expected_owner}: {state:?}"
                )
                .into());
            }
            sleep(Duration::from_millis(25));
        }
    }

    /// Confirms group `group` in `stream` has no pending IDs on node `port`.
    ///
    /// Returns success after blocking Redis reads, or
    /// connection/command/missing-group errors. Panics if ACK has left any
    /// entry in the observed PEL.
    pub fn assert_pending_empty(&self, port: u16, stream: &str, group: &str) -> Result<(), Box<dyn Error>> {
        let (_, pending) = group_state(port, stream, group)?;
        assert!(pending.ids.is_empty(), "ACK must empty the PEL: {pending:?}");
        eprintln!("R13 ACK node={port} PEL=[]");
        Ok(())
    }

    /// Queries Sentinel `sentinel_port` and returns its reported master TCP
    /// port.
    ///
    /// Performs blocking Redis IO and returns client, connection, or
    /// reply-decoding errors.
    fn master_port_at(&self, sentinel_port: u16) -> Result<u16, Box<dyn Error>> {
        master_port_from(sentinel_port)
    }

    /// Returns Some(promoted port) once at least two Sentinels agree on a new
    /// master.
    ///
    /// Returns None without that majority, including when available replies are
    /// insufficient. Performs blocking Sentinel IO and ignores individual query
    /// errors.
    fn promoted_master_port(&self) -> Option<u16> {
        let mut reports = self
            .sentinel_ports
            .iter()
            .filter_map(|port| self.master_port_at(*port).ok());
        let first = reports.next()?;
        let votes = 1 + reports.filter(|port| *port == first).count();
        (first != self.master_port && votes >= 2).then_some(first)
    }

    /// Stops the original master and waits for a majority to report promotion.
    ///
    /// This is the fixture's one-time failover transition. Returns success
    /// after blocking Docker/Redis IO, or process/stop/promotion-deadline
    /// failure errors.
    pub fn stop_original_master(&mut self) -> Result<(), Box<dyn Error>> {
        if let Some(master) = self.containers.first() {
            master.stop()?;
        } else {
            let master = self.children.first_mut().ok_or("missing local Redis master")?;
            let kill_result = master.kill();
            let wait_result = master.wait();
            kill_result?;
            wait_result?;
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if self.promoted_master_port().is_some() {
                return Ok(());
            }
            sleep(Duration::from_millis(200));
        }
        let logs = self.logs();
        Err(format!("Sentinel did not promote the isolated replica; logs:\n{logs}").into())
    }

    /// Waits for all Sentinels to report the original master and a connected
    /// replica.
    ///
    /// Performs blocking Redis reads and brief sleeps. Returns success on
    /// readiness or a readiness error at the polling deadline; individual
    /// query errors are retried.
    fn wait_for_quorum(&self) -> Result<(), Box<dyn Error>> {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            let all_sentinels_ready = self.sentinel_ports.iter().all(|port| {
                self.master_port_at(*port)
                    .is_ok_and(|master_port| master_port == self.master_port)
                    && Client::open(format!("redis://127.0.0.1:{port}/"))
                        .and_then(|client| client.get_connection())
                        .and_then(|mut connection| {
                            cmd("SENTINEL")
                                .arg("CKQUORUM")
                                .arg("qeventbus")
                                .query::<String>(&mut connection)
                        })
                        .is_ok_and(|result| result.starts_with("OK"))
            });
            let healthy_sentinel_count = self
                .sentinel_ports
                .iter()
                .filter(|port| sentinel_has_healthy_replica(**port))
                .count();
            let sentinel_quorum = self.sentinel_ports.len() / 2 + 1;
            let replica_ready = Client::open(format!("redis://127.0.0.1:{}/", self.master_port))
                .and_then(|client| client.get_connection())
                .and_then(|mut connection| cmd("INFO").arg("replication").query::<String>(&mut connection))
                .is_ok_and(|info| info.contains("connected_slaves:1") && info.contains("state=online"));
            if all_sentinels_ready && healthy_sentinel_count >= sentinel_quorum && replica_ready {
                return Ok(());
            }
            sleep(Duration::from_millis(100));
        }
        let replica_states = self
            .sentinel_ports
            .iter()
            .map(|port| format!("{port}: {}", sentinel_replica_state(*port)))
            .collect::<Vec<_>>()
            .join("; ");
        let master_state = Client::open(format!("redis://127.0.0.1:{}/", self.master_port))
            .and_then(|client| client.get_connection())
            .and_then(|mut connection| cmd("INFO").arg("replication").query::<String>(&mut connection))
            .unwrap_or_else(|error| error.to_string());
        let logs = self.logs();
        Err(format!(
            "Redis Sentinel quorum did not become ready; replicas={replica_states}; master={master_state}; logs={logs}"
        )
        .into())
    }
}

/// Queries Sentinel `sentinel_port` for the qeventbus master TCP port.
///
/// Returns that port after blocking Redis IO, or
/// client/connection/reply-decoding errors.
fn master_port_from(sentinel_port: u16) -> Result<u16, Box<dyn Error>> {
    let client = Client::open(format!("redis://127.0.0.1:{sentinel_port}/"))?;
    let mut connection = client.get_connection()?;
    let (_, port): (String, u16) = cmd("SENTINEL")
        .arg("GET-MASTER-ADDR-BY-NAME")
        .arg("qeventbus")
        .query(&mut connection)?;
    Ok(port)
}

fn sentinel_has_healthy_replica(port: u16) -> bool {
    let Ok(client) = Client::open(format!("redis://127.0.0.1:{port}/")) else {
        return false;
    };
    let Ok(mut connection) = client.get_connection() else {
        return false;
    };
    let Ok(replicas) = cmd("SENTINEL")
        .arg("REPLICAS")
        .arg("qeventbus")
        .query::<Vec<Vec<String>>>(&mut connection)
    else {
        return false;
    };
    replicas.iter().any(|replica| {
        let fields: std::collections::HashMap<String, String> = replica
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| (pair[0].clone(), pair[1].clone()))
            .collect();
        fields
            .get("flags")
            .is_some_and(|flags| !flags.contains("s_down") && !flags.contains("o_down"))
            && fields.get("master-link-status").is_some_and(|status| status == "ok")
    })
}

fn sentinel_replica_state(port: u16) -> String {
    Client::open(format!("redis://127.0.0.1:{port}/"))
        .and_then(|client| client.get_connection())
        .and_then(|mut connection| {
            cmd("SENTINEL")
                .arg("REPLICAS")
                .arg("qeventbus")
                .query::<redis::Value>(&mut connection)
        })
        .map_or_else(|error| error.to_string(), |value| format!("{value:?}"))
}

impl Drop for SentinelServer {
    /// Removes only containers and temporary state owned by this fixture.
    ///
    /// Blocks on Testcontainers cleanup and local process IO; cleanup errors
    /// are deliberately ignored.
    fn drop(&mut self) {
        // Remove peers before their mounted temporary directories disappear.
        self.containers.clear();
        drop(self.network.take());
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = &self.directories;
    }
}

fn start_local_redis<const N: usize>(args: [&str; N]) -> Result<Child, Box<dyn Error>> {
    Ok(Command::new("redis-server")
        .args(args)
        .arg("--daemonize")
        .arg("no")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?)
}

/// Returns a currently available loopback TCP port using a temporary listener.
///
/// Performs socket IO and releases the listener before returning. Returns bind
/// or local-address lookup errors; it does not retain a reservation for the
/// caller.
fn free_port() -> Result<u16, Box<dyn Error>> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

/// Returns whether a fixture startup failed while claiming a TCP port.
fn is_port_allocation_conflict(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    error.contains("port is already allocated") || error.contains("address in use")
}

/// Reads group `group` from Redis `stream` on local node `port`.
///
/// Returns its delivery cursor and extended pending reply with up to ten IDs.
/// Performs blocking Redis IO with one-second connection/read/write timeouts.
/// Returns client, connection, timeout-setting, command, or missing-group
/// errors.
fn group_state(port: u16, stream: &str, group: &str) -> Result<(String, StreamPendingCountReply), Box<dyn Error>> {
    let client = Client::open(format!("redis://127.0.0.1:{port}/"))?;
    let mut connection = client.get_connection_with_timeout(Duration::from_secs(1))?;
    connection.set_read_timeout(Some(Duration::from_secs(1)))?;
    connection.set_write_timeout(Some(Duration::from_secs(1)))?;
    let groups: StreamInfoGroupsReply = cmd("XINFO").arg("GROUPS").arg(stream).query(&mut connection)?;
    let cursor = groups
        .groups
        .into_iter()
        .find(|entry| entry.name == group)
        .ok_or("expected consumer group is absent")?
        .last_delivered_id;
    let pending = cmd("XPENDING")
        .arg(stream)
        .arg(group)
        .arg("-")
        .arg("+")
        .arg(10)
        .query(&mut connection)?;
    Ok((cursor, pending))
}

#[cfg(test)]
mod tests {
    use super::is_port_allocation_conflict;

    #[test]
    fn test_port_allocation_conflict_is_retryable() {
        assert!(is_port_allocation_conflict("Redis could not bind: Address in use"));
        assert!(is_port_allocation_conflict("port is already allocated"));
        assert!(!is_port_allocation_conflict("Unable to find image redis:7-alpine"));
    }
}
