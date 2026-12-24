//! Exercise `zakurad build-recovery-trees` against a disposable on-disk database.

use std::{
    path::Path,
    process::{Command, Output, Stdio},
    time::{Duration, Instant},
};

use serde_json::Value;

use zakura_state::{Config, VctFastSyncedChain, VctFastSyncedNode};
use zakurad::config::ZakuradConfig;

/// A checkpoint-synced database on disk, the node that keeps it open, and a config file for it.
struct Fixture {
    chain: VctFastSyncedChain,
    node: VctFastSyncedNode,
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("disposable directory exists");
        let chain = VctFastSyncedChain::generate();
        let mut config = ZakuradConfig::default();
        config.network.network = chain.network().clone();
        // A custom test network can't use the default peers.
        config.network.initial_testnet_peers = Default::default();
        config.network.zakura.bootstrap_peers = Vec::new();
        config.state = Config {
            cache_dir: dir.path().to_owned(),
            ..Config::default()
        };
        let node = chain.node(config.state.clone());
        std::fs::write(
            dir.path().join("zakura.toml"),
            toml::to_string(&config).expect("the config can be written"),
        )
        .expect("the disposable directory is writable");

        Self { chain, node, dir }
    }

    /// Runs the command next to the open database.
    fn run(&self, args: &[&str]) -> Output {
        // Nextest supplies the relocated binary path when running tests from an archive.
        let executable = std::env::var("CARGO_BIN_EXE_zakurad")
            .unwrap_or_else(|_| env!("CARGO_BIN_EXE_zakurad").to_owned());
        let mut child = Command::new(executable)
            .arg("--config")
            .arg(self.dir.path().join("zakura.toml"))
            .arg("build-recovery-trees")
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("zakurad starts");
        let deadline = Instant::now() + Duration::from_secs(60);
        while child
            .try_wait()
            .expect("zakurad status is readable")
            .is_none()
        {
            if Instant::now() >= deadline {
                child.kill().expect("timed-out zakurad can be stopped");
                child.wait().expect("timed-out zakurad is reaped");
                panic!("zakurad build-recovery-trees exceeded 60 seconds");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child
            .wait_with_output()
            .expect("zakurad output is readable")
    }

    /// Runs the command and returns the JSON that it prints.
    fn build(&self, args: &[&str]) -> Value {
        let output = self.run(args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("the command prints JSON")
    }

    /// Runs the command and returns the error that it prints.
    fn fail(&self, args: &[&str]) -> String {
        let output = self.run(args);
        assert_eq!(output.status.code(), Some(1), "{args:?} must be refused");
        assert!(output.stdout.is_empty(), "a failed build prints no trees");
        String::from_utf8(output.stderr).expect("the error is text")
    }
}

/// Returns the pool, root and note count of every printed tree.
fn trees(output: &Value) -> Vec<(Value, Value, Value)> {
    output["trees"]
        .as_array()
        .expect("the output has trees")
        .iter()
        .map(|tree| {
            (
                tree["pool"].clone(),
                tree["root"].clone(),
                tree["notes"].clone(),
            )
        })
        .collect()
}

#[test]
fn interrupted_build_matches_an_uninterrupted_build() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let tip = fixture
        .node
        .state
        .db
        .finalized_tip_height()
        .expect("the fixture has blocks");
    let snapshot = fixture.dir.path().join("trees.json");
    let snapshot = path_text(&snapshot);

    let whole = fixture.build(&["--witness", "sapling:1"]);
    let part = fixture.build(&["--to", "20", "--save-every", "2", "--snapshot", snapshot]);
    let rest = fixture.build(&["--snapshot", snapshot]);

    assert_eq!(whole["height"], tip.0);
    assert_eq!(
        whole["hash"],
        fixture.chain.block(tip).hash().to_string(),
        "the hash is in display order"
    );
    assert_eq!(part["height"], 20);
    assert_eq!(rest["blocks_added"], tip.0 - 20);
    assert_eq!(trees(&rest), trees(&whole));
    assert_eq!(whole["witness"]["position"], 1);
    assert_eq!(
        whole["witness"]["path"]
            .as_array()
            .expect("the witness has a path")
            .len(),
        27
    );

    let sapling = &trees(&whole)[0];
    assert_eq!(sapling.0, "sapling");
    assert_eq!(
        sapling.2,
        fixture.chain.legacy_sapling_tree(tip).count(),
        "the tree has every Sapling note"
    );
}

#[test]
fn refuses_requests_that_it_cannot_answer() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let snapshot = fixture.dir.path().join("trees.json");
    let snapshot = path_text(&snapshot);
    let part = fixture.build(&["--pools", "sapling", "--to", "34", "--snapshot", snapshot]);
    assert_ne!(part["trees"][0]["notes"], 0, "no notes to test with");
    let saved = std::fs::read(snapshot).expect("the snapshot was saved");

    let unused = fixture.dir.path().join("unused.json");
    let error = fixture.fail(&[
        "--to",
        "1000",
        "--save-every",
        "2",
        "--snapshot",
        path_text(&unused),
    ]);
    let tip = fixture.chain.handoff_height().0;
    assert!(
        error.contains(&format!("the finalized tip is {tip}")),
        "unexpected error: {error}"
    );
    assert!(!unused.exists(), "the target is checked before any work");

    for (args, message) in [
        (
            &["--pools", "ironwood"][..],
            "none of the selected shielded pools is active before height 48",
        ),
        (&["--witness", "sapling:1000000"], "no sapling note"),
        (&["--pools", "orchard", "--snapshot", snapshot], "--pools"),
        (&["--to", "33", "--snapshot", snapshot], "the next block"),
        (
            &["--witness", "sapling:0", "--snapshot", snapshot],
            "already past it",
        ),
    ] {
        let error = fixture.fail(args);
        assert!(error.contains(message), "unexpected error: {error}");
    }
    assert_eq!(
        std::fs::read(snapshot).expect("the snapshot is still there"),
        saved,
        "a refused build leaves the snapshot alone"
    );

    let mut malformed: Value = serde_json::from_slice(&saved).expect("a snapshot is JSON");
    malformed["sapling"] = "0101".into();
    std::fs::write(snapshot, malformed.to_string()).expect("the snapshot is writable");
    let error = fixture.fail(&["--snapshot", snapshot]);
    assert!(
        error.contains("the sapling tree in the snapshot is malformed"),
        "unexpected error: {error}"
    );
    assert_eq!(
        error.matches("has the wrong length").count(),
        1,
        "the cause is printed once: {error}"
    );

    std::fs::write(snapshot, "not a snapshot").expect("the snapshot is writable");
    let error = fixture.fail(&["--snapshot", snapshot]);
    assert!(error.contains("malformed"), "unexpected error: {error}");
}

fn path_text(path: &Path) -> &str {
    path.to_str().expect("the temporary path is valid Unicode")
}
