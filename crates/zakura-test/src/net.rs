//! Network testing utility functions for Zebra.

use std::env;

/// The name of the env var that skips Zebra tests which need reliable,
/// fast network connectivity.
///
/// We use a constant so that the compiler detects typos.
const SKIP_NETWORK_TESTS: &str = "SKIP_NETWORK_TESTS";

/// The name of the env var that skips Zebra's IPv6 tests.
///
/// We use a constant so that the compiler detects typos.
const SKIP_IPV6_TESTS: &str = "SKIP_IPV6_TESTS";

/// Should we skip Zebra tests which need reliable, fast network connectivity?
//
// TODO: separate "good and reliable" from "any network"?
#[allow(clippy::print_stderr)]
pub fn zebra_skip_network_tests() -> bool {
    if env::var_os(SKIP_NETWORK_TESTS).is_some() {
        // This message is captured by the test runner, use
        // `cargo test -- --nocapture` to see it.
        eprintln!("Skipping network test because '$SKIP_NETWORK_TESTS' is set.");
        return true;
    }

    false
}

/// Should we skip Zebra tests which need a local IPv6 network stack and
/// IPv6 interface addresses?
///
/// Since `zebra_skip_network_tests` only disables tests which need reliable network connectivity,
/// we allow IPv6 tests even when `SKIP_NETWORK_TESTS` is set.
#[allow(clippy::print_stderr)]
pub fn zebra_skip_ipv6_tests() -> bool {
    if env::var_os(SKIP_IPV6_TESTS).is_some() {
        eprintln!("Skipping IPv6 network test because '$SKIP_IPV6_TESTS' is set.");
        return true;
    }

    // TODO: if we separate "good and reliable" from "any network",
    //       also skip IPv6 tests when we're skipping all network tests.
    false
}

#[cfg(windows)]
/// Returns a random port number from the ephemeral port range.
///
/// Does not check if the port is already in use. It's impossible to do this
/// check in a reliable, cross-platform way.
///
/// ## Usage
///
/// If you want a once-off random unallocated port, use
/// `random_unallocated_port`. Don't use this function if you don't need
/// to - it has a small risk of port conflicts.
///
/// Use this function when you need to use the same random port multiple
/// times. For example: setting up both ends of a connection, or reusing
/// the same port multiple times.
pub fn random_known_port() -> u16 {
    use rand_10::RngExt;
    // Use the intersection of the IANA/Windows/macOS ephemeral port range,
    // and the Linux ephemeral port range:
    //   - https://en.wikipedia.org/wiki/Ephemeral_port#Range
    // excluding ports less than 53500, to avoid:
    //   - typical Hyper-V reservations up to 52000:
    //      - https://github.com/googlevr/gvr-unity-sdk/issues/1002
    //      - https://github.com/docker/for-win/issues/3171
    //   - the MOM-Clear port 51515
    //      - https://docs.microsoft.com/en-us/troubleshoot/windows-server/networking/service-overview-and-network-port-requirements
    //   - the LDAP Kerberos byte-swapped reservation 53249
    //      - https://docs.microsoft.com/en-us/troubleshoot/windows-server/identity/ldap-kerberos-server-reset-tcp-sessions
    //   - macOS and Windows sequential ephemeral port allocations,
    //     starting from 49152:
    //      - https://dataplane.org/ephemeralports.html

    rand_10::rng().random_range(53500..60999)
}

#[cfg(not(windows))]
/// Returns a port that is free now, that this process has not returned before, and that the
/// operating system does not assign by itself.
///
/// The port is below the Linux and macOS ephemeral port ranges. A port from inside those ranges
/// is unsafe to reserve this way: after this function releases it, the OS can assign it to any
/// socket that binds port 0 or opens a connection, before the caller binds it.
///
/// ## Usage
///
/// If you want a once-off random unallocated port, use
/// `random_unallocated_port`. Don't use this function if you don't need
/// to - another process can still bind the port before the caller does.
///
/// Use this function when you need to use the same random port multiple
/// times. For example: setting up both ends of a connection, or reusing
/// the same port multiple times.
///
/// ## Panics
///
/// If every candidate port is in use.
pub fn random_known_port() -> u16 {
    use std::{
        collections::hash_map::RandomState,
        hash::BuildHasher,
        net::{Ipv4Addr, TcpListener},
        ops::Range,
        sync::{
            atomic::{AtomicU64, Ordering},
            LazyLock,
        },
    };

    // Above the default zcashd and Zakura ports, and below the Linux ephemeral range, which
    // starts at 32768. The macOS range starts at 49152.
    const PORTS: Range<u16> = 20_000..32_768;

    // Each test process starts at a random port, then counts up so that it never repeats one.
    static NEXT: LazyLock<AtomicU64> =
        LazyLock::new(|| AtomicU64::new(RandomState::new().hash_one(std::process::id())));

    let count = u64::from(PORTS.end - PORTS.start);
    (0..count)
        .map(|_| {
            let offset = NEXT.fetch_add(1, Ordering::Relaxed) % count;
            PORTS.start + u16::try_from(offset).expect("offset is less than a u16 range length")
        })
        .find(|port| TcpListener::bind((Ipv4Addr::LOCALHOST, *port)).is_ok())
        .expect("needs an available port")
}

/// Returns the "magic" port number that tells the operating system to
/// choose a random unallocated port.
///
/// The OS chooses a different port each time it opens a connection or
/// listener with this magic port number.
///
/// ## Usage
///
/// See the usage note for `random_known_port`.
pub fn random_unallocated_port() -> u16 {
    0
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::collections::HashSet;

    use super::random_known_port;

    /// The OS must not be able to assign a known port to another socket, and one test must not
    /// get the same known port for two listeners.
    #[test]
    fn known_ports_are_distinct_and_never_os_assigned() {
        let range = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
            .expect("Linux exposes the ephemeral port range");
        let first_ephemeral: u16 = range
            .split_whitespace()
            .next()
            .and_then(|port| port.parse().ok())
            .expect("the range starts with a port number");

        let ports: Vec<u16> = (0..500).map(|_| random_known_port()).collect();

        assert!(ports.iter().all(|port| *port < first_ephemeral));
        assert_eq!(ports.iter().collect::<HashSet<_>>().len(), ports.len());
    }
}
