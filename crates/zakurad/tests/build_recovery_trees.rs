//! Exercise `zakurad build-recovery-trees` against a disposable on-disk database.

use std::{
    path::Path,
    process::{Command, Output, Stdio},
    time::{Duration, Instant},
};

use serde_json::Value;

use zakura_chain::{
    block::Height,
    recovery_tree::{Node, Sapling, SaplingRecoveryTree},
};
use zakura_state::{Config, VctFastSyncedChain, VctFastSyncedNode};
use zakurad::config::ZakuradConfig;

/// A checkpoint-synced database on disk, the node that keeps it open, and a config file for it.
struct Fixture {
    chain: VctFastSyncedChain,
    _node: VctFastSyncedNode,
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

        Self {
            chain,
            _node: node,
            dir,
        }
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
            .current_dir(self.dir.path())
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

/// Hashes a printed Sapling path from the leaf up.
fn root_of_sapling_path(witness: &Value) -> String {
    let bytes = |value: &Value| {
        hex::decode(value.as_str().expect("the hash is text")).expect("the hash is hex")
    };
    let position = witness["position"]
        .as_u64()
        .expect("the note has a position");
    let position = u32::try_from(position).expect("a position has 32 bits");
    let leaf = bytes(&witness["leaf"])
        .try_into()
        .expect("the leaf has the length of a Sapling leaf");

    let root = witness["path"]
        .as_array()
        .expect("the witness has a path")
        .iter()
        .zip(0..)
        .fold(
            Node::<Sapling>::leaf(position, &leaf),
            |node, (sibling, level)| {
                // It is null where the tree has no notes to the right yet.
                let sibling = (!sibling.is_null()).then(|| {
                    Node::from_bytes(bytes(sibling).try_into().expect("a hash has 32 bytes"))
                });
                if position >> level & 1 == 0 {
                    Node::parent(level, position, &node, sibling.as_ref())
                } else {
                    let left = sibling.expect("a right child has a left sibling");
                    Node::parent(level, position, &left, Some(&node))
                }
            },
        );
    hex::encode(root.to_bytes())
}

#[test]
fn prints_every_tree_and_the_path_of_a_note() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let tip = fixture.chain.handoff_height();

    let whole = fixture.build(&["--witness", "sapling:1"]);

    assert_eq!(whole["height"], tip.0);
    assert_eq!(
        whole["hash"],
        fixture.chain.block(tip).hash().to_string(),
        "the hash is in display order"
    );
    let sapling = &trees(&whole)[0];
    assert_eq!(sapling.0, "sapling");
    assert_eq!(
        sapling.2,
        fixture.chain.legacy_sapling_tree(tip).count(),
        "the tree has every Sapling note"
    );
    assert_eq!(whole["witness"]["pool"], "sapling");
    assert_eq!(whole["witness"]["position"], 1);
    assert_eq!(root_of_sapling_path(&whole["witness"]), sapling.1);
}

/// A build that fails partway keeps its last save, and the next run continues from it.
#[test]
fn failed_build_continues_from_its_last_save() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let tip = fixture.chain.handoff_height();
    let snapshot = fixture.dir.path().join("trees.json");

    // The same chain, in another database that lost the body of one block.
    let missing = Height(37);
    let damaged_dir = tempfile::tempdir().expect("disposable directory exists");
    let damaged = fixture.chain.node(Config {
        cache_dir: damaged_dir.path().to_owned(),
        ..Config::default()
    });
    damaged.delete_block_body(missing);

    let error = fixture.fail(&[
        "--cache-dir",
        path_text(damaged_dir.path()),
        "--save-every",
        "2",
        "--snapshot",
        path_text(&snapshot),
    ]);
    assert!(
        error.contains("block 37 has missing transactions"),
        "unexpected error: {error}"
    );

    // The build starts at height 15, so the save before the missing block is at height 36.
    let saved = std::fs::read(&snapshot).expect("the failed build saved its progress");
    let saved: Value = serde_json::from_slice(&saved).expect("a snapshot is JSON");
    assert_eq!(saved["height"], 36);

    let rest = fixture.build(&["--snapshot", path_text(&snapshot)]);
    let whole = fixture.build(&[]);
    assert_eq!(rest["blocks_added"], tip.0 - 36);
    assert_eq!(trees(&rest), trees(&whole));
    let sapling = &rest["trees"][0];
    let notes = sapling["notes"].as_u64().expect("the count is a number");
    let added = sapling["notes_added"]
        .as_u64()
        .expect("the count is a number");
    assert!(added < notes, "the saved tree had notes: {sapling}");
}

/// The config has an archive node, but `--cache-dir` can also name the database of a pruned one. A saved
/// build can go on there after the blocks that are gone.
#[test]
fn continues_a_save_in_a_pruned_database() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let snapshot = fixture.dir.path().join("trees.json");
    // A file name without a directory is a file in the working directory.
    fixture.build(&["--to", "36", "--snapshot", "trees.json"]);
    assert!(snapshot.exists());

    let pruned_dir = tempfile::tempdir().expect("disposable directory exists");
    let pruned = fixture.chain.node(Config {
        cache_dir: pruned_dir.path().to_owned(),
        ..Config::default()
    });
    pruned.prune_below(Height(37));
    let pruned_dir = path_text(pruned_dir.path());

    let error = fixture.fail(&["--cache-dir", pruned_dir]);
    assert!(error.contains("has missing transactions"), "{error}");
    let rest = fixture.build(&["--cache-dir", pruned_dir, "--snapshot", "trees.json"]);
    assert_eq!(rest["blocks_added"], fixture.chain.handoff_height().0 - 36);
    assert_eq!(trees(&rest), trees(&fixture.build(&[])));
}

#[test]
fn interrupted_witness_resumes_from_a_save_after_the_note() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let snapshot = fixture.dir.path().join("witness.json");
    let args = [
        "--witness",
        "sapling:0",
        "--snapshot",
        path_text(&snapshot),
        "--save-every",
        "2",
    ];
    let damaged_dir = tempfile::tempdir().expect("disposable directory exists");
    let damaged = fixture.chain.node(Config {
        cache_dir: damaged_dir.path().to_owned(),
        ..Config::default()
    });
    damaged.delete_block_body(Height(37));
    let mut interrupted = vec!["--cache-dir", path_text(damaged_dir.path())];
    interrupted.extend(args);
    assert!(fixture
        .fail(&interrupted)
        .contains("block 37 has missing transactions"));

    let resumed = fixture.build(&args);
    let whole = fixture.build(&["--witness", "sapling:0"]);
    assert_eq!(
        resumed["blocks_added"],
        fixture.chain.handoff_height().0 - 36
    );
    assert_eq!(trees(&resumed), trees(&whole));
    assert_eq!(resumed["witness"], whole["witness"]);
    assert_eq!(
        root_of_sapling_path(&resumed["witness"]),
        trees(&resumed)[0].1
    );
    let roots_only = fixture.build(&["--snapshot", path_text(&snapshot)]);
    assert!(roots_only.get("witness").is_none());
    assert_eq!(fixture.build(&args)["witness"], whole["witness"]);
    let error = fixture.fail(&["--snapshot", path_text(&snapshot), "--witness", "orchard:0"]);
    assert!(
        error.contains("already following the sapling note at position 0"),
        "{error}"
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

    let impossible = format!("sapling:{}", SaplingRecoveryTree::CAPACITY);
    let error = fixture.fail(&["--witness", &impossible, "--snapshot", snapshot]);
    assert_eq!(
        std::fs::read(snapshot).expect("the snapshot is still there"),
        saved,
        "an impossible position must not change the saved build"
    );
    assert!(
        error.contains("outside the sapling recovery tree"),
        "{error}"
    );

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
        (&["--network", "Mainnet"], "/mainnet"),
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

    let mut old: Value = serde_json::from_slice(&saved).expect("a snapshot is JSON");
    old["construction"] = "another_hash".into();
    std::fs::write(snapshot, old.to_string()).expect("the snapshot is writable");
    let error = fixture.fail(&["--snapshot", snapshot]);
    assert!(
        error.contains("the snapshot has another_hash trees"),
        "unexpected error: {error}"
    );

    let mut malformed: Value = serde_json::from_slice(&saved).expect("a snapshot is JSON");
    malformed["sapling"]["tree"] = "0101".into();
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
