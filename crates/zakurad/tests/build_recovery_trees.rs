//! Exercise `zakurad build-recovery-trees` against a disposable on-disk database.

use std::{
    path::Path,
    process::{Command, Output, Stdio},
    time::{Duration, Instant},
};

use serde_json::Value;

use zakura_chain::{
    block::{self, Height},
    parameters::{
        testnet::ConfiguredCheckpoints, HardcodedRecoveryTrees, RecoveryFrontier, RecoveryRoot,
    },
    recovery_tree::{
        Node, Orchard, RecoveryPool, RecoveryTree, Sapling, SaplingRecoveryTree, CLOSED_POOL_DEPTH,
        RECOVERY_TREE_CONSTRUCTION,
    },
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
        Self::with_chain(VctFastSyncedChain::generate(), None)
    }

    /// Stores `chain`, with a config that freezes the Sapling pool at `freeze`.
    fn with_chain(chain: VctFastSyncedChain, freeze: Option<Height>) -> Self {
        let dir = tempfile::tempdir().expect("disposable directory exists");
        let mut config = ZakuradConfig::default();
        config.network.network = chain.network().clone();
        // A custom test network can't use the default peers.
        config.network.initial_testnet_peers = Default::default();
        config.network.zakura.bootstrap_peers = Vec::new();
        config.consensus.shielded_pool_freeze_heights.sapling = freeze;
        config.state = Config {
            cache_dir: dir.path().to_owned(),
            ..Config::default()
        };
        let node = chain.node(config.state.clone());
        let mut config = toml::Table::try_from(&config).expect("the config can be written");
        if freeze.is_some() {
            // A configured freeze must be above the last checkpoint. The default ones are far above
            // this chain.
            let last = Height(30);
            let checkpoints = vec![
                (Height(0), chain.network().genesis_hash()),
                (last, chain.block(last).hash()),
            ];
            config["network"]["network"]["checkpoints"] =
                toml::Value::try_from(ConfiguredCheckpoints::HeightsAndHashes(checkpoints))
                    .expect("the checkpoints can be written");
        }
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

/// The printed constants are the trees of the blocks up to the end of each pool.
#[test]
fn prints_the_values_for_a_release() {
    let _init_guard = zakura_test::init();
    // The last block is right before Ironwood activates, and there are Orchard notes by then.
    let chain = VctFastSyncedChain::generate_past_nu5(12);
    let tip = chain.handoff_height();
    let freeze = Height(tip.0 + 1);
    let fixture = Fixture::with_chain(chain, Some(freeze));

    let output = fixture.run(&[]);
    let stderr = String::from_utf8(output.stderr).expect("the constants are text");
    assert!(output.status.success(), "{stderr}");
    let (before, constants) = stderr
        .split_once("constants:\n")
        .expect("the command prints the constants");
    // The chain is much too short for a final freeze.
    let is_final_at = format!("only final at height {}", freeze.0 + 1_000);
    assert!(before.contains(&is_final_at), "{stderr}");

    let sapling = tree_from_blocks::<Sapling>(&fixture.chain, tip);
    let orchard = tree_from_blocks::<Orchard>(&fixture.chain, tip);
    let hash = |height| fixture.chain.block(height).hash();
    let expected = HardcodedRecoveryTrees {
        sapling: None,
        orchard: Some(RecoveryFrontier::new(tip, hash(tip), &orchard)),
        // Ironwood is not active yet.
        ..HardcodedRecoveryTrees::NONE
    };
    assert!(
        sapling.size() > 0 && orchard.size() > 1,
        "no notes to test with"
    );
    assert_eq!(parse_constants(constants), expected);
    let report: Value = serde_json::from_slice(&output.stdout).expect("the command prints JSON");
    assert_eq!(
        trees(&report)[0].1,
        hex::encode(sapling.root().expect("Sapling has notes").to_bytes())
    );

    // A pending freeze caps the Sapling report even when later blocks use Sapling.
    let ignored_freeze = Height(37);
    let ignores_freeze = Fixture::with_chain(
        VctFastSyncedChain::generate_past_nu5(12),
        Some(ignored_freeze),
    );
    let capped = ignores_freeze.build(&[]);
    assert_eq!(capped["height"], tip.0);
    assert_eq!(capped["trees"][0]["last_height"], ignored_freeze.0 - 1);
    assert_eq!(capped["trees"][1]["last_height"], tip.0);
    let pending = "only final at height 1037";
    for (fixture, args, reason) in [
        (
            &fixture,
            &["--to", "35"][..],
            "the build ended at height 35",
        ),
        (&ignores_freeze, &[], pending),
        (&ignores_freeze, &["--to", "36"], pending),
        (&Fixture::new(), &[], "no height is set"),
    ] {
        let output = fixture.run(args);
        let stderr = String::from_utf8(output.stderr).expect("the constants are text");
        assert!(output.status.success(), "{stderr}");
        assert!(stderr.contains("\n    sapling: None,\n"), "{stderr}");
        assert!(stderr.contains(reason), "{stderr}");
    }

    // There is nothing to say about a tree that was not asked for.
    let output = fixture.run(&["--pools", "orchard"]);
    let stderr = String::from_utf8(output.stderr).expect("the constants are text");
    assert!(output.status.success(), "{stderr}");
    assert!(!stderr.contains("Sapling"), "{stderr}");
}

/// Returns the tree with the notes of every block of `chain` up to the one at `last`.
fn tree_from_blocks<P: RecoveryPool>(
    chain: &VctFastSyncedChain,
    last: Height,
) -> RecoveryTree<P, CLOSED_POOL_DEPTH> {
    let mut tree = RecoveryTree::default();
    for height in 0..=last.0 {
        tree.append_block(&chain.block(Height(height)))
            .expect("the notes fit");
    }
    tree
}

/// Reads printed constants with only an Orchard frontier. Checks
/// that nothing but the numbers differs from what belongs in the source.
fn parse_constants(text: &str) -> HardcodedRecoveryTrees {
    let code: String = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .flat_map(|line| line.chars().filter(|char| !char.is_whitespace()))
        .collect();
    // The name has digits too.
    let construction = format!("construction:\"{RECOVERY_TREE_CONSTRUCTION}\",");
    assert_eq!(code.matches(&construction).count(), 1, "{code}");
    let code = code.replace(&construction, "");
    let is_number = |word: &&str| word.starts_with(|first: char| first.is_ascii_digit());
    let numbers: Vec<u64> = code
        .split(|char: char| !char.is_ascii_alphanumeric())
        .filter(is_number)
        .map(|word| match word.strip_prefix("0x") {
            Some(hex) => u64::from_str_radix(hex, 16),
            None => word.parse(),
        })
        .collect::<Result<_, _>>()
        .expect("the numbers are valid");
    let mut numbers = numbers.into_iter().peekable();

    let end = parse_root(&mut numbers);
    let mut hashes = Vec::new();
    while numbers.peek().is_some() {
        hashes.push(parse_bytes(&mut numbers));
    }

    let bytes = |bytes: &[u8; 32]| {
        let bytes: Vec<_> = bytes.iter().map(|byte| format!("0x{byte:02x}")).collect();
        format!("[{}]", bytes.join(","))
    };
    let root = |end: &RecoveryRoot| {
        format!(
            "RecoveryRoot{{height:Height({}),hash:block::Hash({}),notes:{},root:Some({}),}}",
            end.height.0,
            bytes(&end.hash.0),
            end.notes,
            bytes(&end.root.expect("the tree has notes"))
        )
    };
    let frontier: String = hashes.iter().map(|hash| bytes(hash) + ",").collect();
    assert_eq!(
        code,
        format!(
            "HardcodedRecoveryTrees{{sapling:None,orchard:Some(RecoveryFrontier{{end:{},\
             hashes:Cow::Borrowed(&[{frontier}]),}}),ironwood:None,}}",
            root(&end)
        )
    );

    HardcodedRecoveryTrees {
        orchard: Some(RecoveryFrontier {
            end,
            hashes: hashes.into(),
        }),
        ..HardcodedRecoveryTrees::NONE
    }
}

fn parse_root(numbers: &mut impl Iterator<Item = u64>) -> RecoveryRoot {
    let mut number = || numbers.next().expect("a root has every number");
    let height = Height(u32::try_from(number()).expect("the height is small"));
    let hash = block::Hash(parse_bytes(numbers));
    let notes = numbers.next().expect("a root has a note count");
    RecoveryRoot {
        height,
        hash,
        notes,
        root: Some(parse_bytes(numbers)),
    }
}

fn parse_bytes(numbers: &mut impl Iterator<Item = u64>) -> [u8; 32] {
    std::array::from_fn(|_| {
        let byte = numbers.next().expect("a hash has 32 bytes");
        u8::try_from(byte).expect("each part of a hash is a byte")
    })
}

/// The config of an archive node can have an option that a pruned node refuses. The command opens another
/// database like a pruned node, but only reads it.
#[test]
fn ignores_the_recompute_of_the_config() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let path = fixture.dir.path().join("zakura.toml");
    let config = std::fs::read_to_string(&path).expect("the config is readable");
    let mut config: toml::Table = config.parse().expect("the config is valid");
    config["state"]["recompute_recovery_trees"] = true.into();
    std::fs::write(&path, config.to_string()).expect("the config is writable");

    let output = fixture.build(&["--cache-dir", path_text(fixture.dir.path())]);

    assert_eq!(output["height"], fixture.chain.handoff_height().0);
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

/// Returns the part of a section roots file for a pool whose notes all fit in one section.
fn section_roots_of_pool<P: RecoveryPool>(
    chain: &VctFastSyncedChain,
    pool: u8,
    last: Height,
) -> Vec<u8> {
    let tree = tree_from_blocks::<P>(chain, last);
    let hash = |level| {
        let node = tree.last_subtree_root(level).expect("the pool has notes");
        node.to_bytes()
    };

    [
        &[pool][..],
        &last.0.to_le_bytes(),
        &chain.block(last).hash().0,
        &tree.size().to_le_bytes(),
        &hash(CLOSED_POOL_DEPTH),
        &1_u32.to_le_bytes(),
        &hash(16),
        &last.0.to_le_bytes(),
    ]
    .concat()
}

/// The section roots file has the specified bytes, also when the build was interrupted, and nothing else
/// that the command does depends on it.
#[test]
fn writes_the_section_roots() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::with_chain(VctFastSyncedChain::generate_past_nu5(12), None);
    let tip = fixture.chain.handoff_height();
    let in_dir = |name: &str| fixture.dir.path().join(name);
    let (roots, snapshot) = (in_dir("sections.bin"), in_dir("trees.json"));

    let network = fixture.chain.network().to_string();
    let name_length = u8::try_from(network.len()).expect("the name is short");
    let expected = [
        &b"ZRSR\x01"[..],
        &[name_length],
        network.as_bytes(),
        // The section level, and the number of pools. Ironwood is not active yet.
        &[16, 2],
        &section_roots_of_pool::<Sapling>(&fixture.chain, b'S', tip),
        &section_roots_of_pool::<Orchard>(&fixture.chain, b'O', tip),
    ]
    .concat();

    std::fs::write(&roots, "an older file").expect("the directory is writable");
    let with = fixture.build(&["--section-roots", path_text(&roots)]);
    let without = fixture.build(&[]);
    assert_eq!(trees(&with), trees(&without));
    assert_eq!(read(&roots), expected);

    // The first run ends early, and the second one continues from its snapshot.
    std::fs::remove_file(&roots).expect("the file exists");
    let args = [
        "--section-roots",
        path_text(&roots),
        "--snapshot",
        path_text(&snapshot),
    ];
    fixture.build(&[&args[..], &["--to", "34"]].concat());
    assert_ne!(read(&roots), expected, "the first run has fewer blocks");
    let partial = read(&roots);
    let rest = fixture.build(&["--snapshot", path_text(&snapshot)]);
    assert_eq!(rest["blocks_added"], tip.0 - 34);
    assert_eq!(read(&roots), partial, "no export was requested");
    fixture.build(&args);
    assert_eq!(read(&roots), expected);

    // Without the option, the snapshot is as before, and can't be continued with the option.
    let plain = in_dir("plain.json");
    fixture.build(&["--to", "34", "--snapshot", path_text(&plain)]);
    let saved = read(&plain);
    assert!(!String::from_utf8_lossy(&saved).contains("section"));
    let error = fixture.fail(&[
        "--section-roots",
        path_text(&roots),
        "--snapshot",
        path_text(&plain),
    ]);
    assert!(
        error.contains("section roots were not recorded: start again without the snapshot"),
        "unexpected error: {error}"
    );
    assert_eq!(read(&plain), saved, "the snapshot is left alone");

    for (args, message) in [
        (
            &["--section-roots", path_text(fixture.dir.path())][..],
            "needs a file",
        ),
        (
            &[
                "--section-roots",
                path_text(&plain),
                "--snapshot",
                path_text(&plain),
            ],
            "different files",
        ),
        (
            &["--section-roots", path_text(&roots), "--to", "1000"],
            "the finalized tip is",
        ),
    ] {
        let error = fixture.fail(args);
        assert!(error.contains(message), "unexpected error: {error}");
    }
    assert_eq!(
        read(&roots),
        expected,
        "a refused build leaves the file alone"
    );
}

fn read(path: &Path) -> Vec<u8> {
    std::fs::read(path).expect("the command wrote the file")
}

/// A build can take hours, so a path that the section roots can't be written to is refused before it.
#[test]
fn refuses_a_bad_section_roots_path_before_the_build() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let in_dir = |name: &str| fixture.dir.path().join(name);
    std::fs::write(in_dir("file"), "a file").expect("the directory is writable");

    let refuse = |name: &str| {
        let error = fixture.fail(&["--section-roots", path_text(&in_dir(name))]);
        assert!(error.contains("--section-roots"), "{name}: {error}");
        assert!(!error.contains("added blocks"), "{name}: {error}");
    };
    refuse("missing/");
    refuse("file/");
    refuse("file/roots.bin");
    assert_eq!(read(&in_dir("file")), b"a file");

    #[cfg(unix)]
    {
        use std::{fs::Permissions, os::unix::fs::PermissionsExt};

        let read_only = in_dir("read-only");
        std::fs::create_dir(&read_only).expect("the directory is writable");
        std::fs::write(read_only.join("old.bin"), "old roots").expect("the directory is writable");
        std::fs::set_permissions(&read_only, Permissions::from_mode(0o555))
            .expect("the owner can change the permissions");
        // Root can write to it anyway.
        if std::fs::write(read_only.join("probe"), "").is_err() {
            refuse("read-only/new.bin");
            // The command replaces a file, so it is not enough that the old one is writable.
            refuse("read-only/old.bin");
        }
        std::fs::set_permissions(&read_only, Permissions::from_mode(0o755))
            .expect("the owner can change the permissions");
    }

    // The command replaces what is at the path, so anything but an ordinary file there would be lost.
    #[cfg(unix)]
    {
        use std::os::unix::{fs::symlink, net::UnixListener};

        symlink(in_dir("file"), in_dir("link")).expect("the directory is writable");
        symlink(in_dir("nowhere"), in_dir("dangling")).expect("the directory is writable");
        let _socket = UnixListener::bind(in_dir("socket")).expect("the directory is writable");
        for name in ["link", "dangling", "socket", "new/../link"] {
            let error = fixture.fail(&["--section-roots", path_text(&in_dir(name))]);
            assert!(error.contains("needs an ordinary file"), "{name}: {error}");
            assert!(!error.contains("added blocks"), "{name}: {error}");
            let found = std::fs::symlink_metadata(in_dir(name)).expect("the path is left alone");
            assert!(!found.is_file(), "{name} was replaced by a file");
        }
        assert_eq!(read(&in_dir("file")), b"a file");
        assert!(!in_dir("nowhere").exists());
    }

    // The check leaves nothing behind when the build is refused for another reason.
    let roots = in_dir("roots.bin");
    fixture.fail(&["--section-roots", path_text(&roots), "--to", "1000"]);
    assert!(!roots.exists());
}

/// A name without a directory means the current one, and a missing directory is created.
#[test]
fn accepts_any_path_for_a_new_section_roots_file() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    // The command runs in this directory.
    let in_dir = |name: &str| fixture.dir.path().join(name);

    fixture.build(&["--section-roots", "roots.bin"]);
    fixture.build(&["--section-roots", "new/directory/roots.bin"]);
    // A file name can have 255 bytes on most disks, so there is little room for a longer temporary one.
    let long_name = "r".repeat(250);
    fixture.build(&["--section-roots", &long_name]);

    let roots = read(&in_dir("roots.bin"));
    assert!(roots.starts_with(b"ZRSR"));
    assert_eq!(read(&in_dir("new/directory/roots.bin")), roots);
    assert_eq!(read(&in_dir(&long_name)), roots);
}

/// The snapshot directory cannot also be the section roots file.
#[test]
fn refuses_to_use_the_snapshot_directory_for_section_roots() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let roots = fixture.dir.path().join("roots");
    let snapshot = roots.join("trees.json");
    let error = fixture.fail(&[
        "--section-roots",
        path_text(&roots),
        "--snapshot",
        path_text(&snapshot),
    ]);
    assert!(error.contains("needs a file"), "{error}");
    assert!(!snapshot.exists());
}

/// The section roots never replace the saved progress, however the two paths are written.
#[test]
fn refuses_to_write_the_section_roots_over_the_snapshot() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let in_dir = |name: &str| fixture.dir.path().join(name);
    std::fs::create_dir(in_dir("sub")).expect("the directory is writable");
    let mut other_names = vec!["sub/../trees.json"];

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(fixture.dir.path(), in_dir("link"))
            .expect("the directory is writable");
        other_names.push("link/trees.json");
    }
    // Some disks ignore case.
    std::fs::write(in_dir("probe"), "").expect("the directory is writable");
    if in_dir("PROBE").exists() {
        other_names.push("TREES.json");
    }

    let snapshot = in_dir("trees.json");
    // The snapshot path only resolves once the command creates its parent directory.
    let error = fixture.fail(&[
        "--snapshot",
        path_text(&in_dir("missing/../trees.json")),
        "--section-roots",
        path_text(&snapshot),
    ]);
    assert!(error.contains("different files"), "{error}");
    assert!(!snapshot.exists());

    let refuse = |roots: &str| {
        let error = fixture.fail(&[
            "--snapshot",
            path_text(&snapshot),
            "--section-roots",
            path_text(&in_dir(roots)),
        ]);
        assert!(error.contains("different files"), "{roots}: {error}");
    };
    for roots in &other_names {
        refuse(roots);
        assert!(!snapshot.exists(), "the check leaves no file behind");
    }

    fixture.build(&["--snapshot", path_text(&snapshot)]);
    let saved = read(&snapshot);
    for roots in &other_names {
        refuse(roots);
        assert_eq!(read(&snapshot), saved, "the progress is left alone");
    }
}

/// The section roots file is for publishing, so others can read it if they can read other new files.
#[cfg(unix)]
#[test]
fn section_roots_have_ordinary_permissions() {
    use std::{fs::Permissions, os::unix::fs::PermissionsExt};

    let _init_guard = zakura_test::init();
    let fixture = Fixture::new();
    let in_dir = |name: &str| fixture.dir.path().join(name);
    let mode = |path: &Path| {
        let metadata = std::fs::metadata(path).expect("the file exists");
        metadata.permissions().mode() & 0o777
    };
    let (roots, snapshot) = (in_dir("roots.bin"), in_dir("trees.json"));
    let args = [
        "--section-roots",
        path_text(&roots),
        "--snapshot",
        path_text(&snapshot),
    ];

    let ordinary = in_dir("ordinary");
    std::fs::write(&ordinary, "").expect("the directory is writable");
    fixture.build(&args);
    assert_eq!(mode(&roots), mode(&ordinary));
    assert_eq!(mode(&snapshot), 0o600, "the snapshot stays private");

    // A file that is replaced keeps its permissions.
    std::fs::set_permissions(&roots, Permissions::from_mode(0o644))
        .expect("the owner can change the permissions");
    fixture.build(&args);
    assert_eq!(mode(&roots), 0o644);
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

    let mut other_end: Value = serde_json::from_slice(&saved).expect("a snapshot is JSON");
    other_end["sapling"]["last_height"] = 33.into();
    std::fs::write(snapshot, other_end.to_string()).expect("the snapshot is writable");
    let error = fixture.fail(&["--snapshot", snapshot]);
    assert!(
        error.contains(
            "holds the blocks up to height 33, but this build needs the blocks up to height 34: \
             check that the snapshot was made with the same freeze height"
        ),
        "unexpected error: {error}"
    );

    let error = fixture.fail(&["--snapshot", path_text(fixture.dir.path())]);
    assert!(
        error.contains("can't read the snapshot"),
        "unexpected error: {error}"
    );

    std::fs::write(snapshot, "not a snapshot").expect("the snapshot is writable");
    let error = fixture.fail(&["--snapshot", snapshot]);
    assert!(error.contains("malformed"), "unexpected error: {error}");
}

fn path_text(path: &Path) -> &str {
    path.to_str().expect("the temporary path is valid Unicode")
}
