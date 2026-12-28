#!/usr/bin/env python3
"""List publishable crates needing semver checks for a Git diff."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib


# The Cargo.lock source of Common crates that the root `[patch.crates-io]`
# takes from git.
COMMON_GIT_SOURCE = re.compile(r"git\+https://github\.com/zakura-core/common(?:\.git)?(?:[?#]|$)")

# `zakura` is the node binary package, rather than a supported Rust library API.
# Its command and configuration types can change without library SemVer bumps.
# Keep the internal QUIC transport excluded while checking its dependents.
# `zakura-rt` and `zakura-mmr-tree` have no stable crates.io
# release yet, so they have no baseline to check against. Remove each after its
# first stable publish; their dependents remain checked.
SEMVER_ENFORCEMENT_EXCLUSIONS = {"zakura", "zakura-quic", "zakura-rt", "zakura-mmr-tree", "zakura-mempool"}


def is_publishable(package):
    publish = package.get("publish")
    return publish is None or bool(publish)


def package_graph(metadata):
    workspace_ids = set(metadata["workspace_members"])
    packages = {
        package["id"]: package
        for package in metadata["packages"]
        if package["id"] in workspace_ids
    }
    roots = {
        package_id: Path(package["manifest_path"]).parent.resolve()
        for package_id, package in packages.items()
    }
    owners = {root: package_id for package_id, root in roots.items()}
    reverse_dependencies = {package_id: set() for package_id in packages}

    for dependent_id, package in packages.items():
        for dependency in package["dependencies"]:
            dependency_path = dependency.get("path")
            if dependency.get("kind") == "dev" or dependency_path is None:
                continue

            dependency_id = owners.get(Path(dependency_path).resolve())
            if dependency_id is not None:
                reverse_dependencies[dependency_id].add(dependent_id)

    return packages, roots, reverse_dependencies


def directly_changed_packages(metadata, changed_files):
    packages, roots, _ = package_graph(metadata)
    workspace_root = Path(metadata["workspace_root"]).resolve()
    changed_paths = [Path(path) for path in changed_files]

    # Registry patches affect fresh resolution for every semver build.
    if any(
        path in changed_paths
        for path in (
            Path("Cargo.toml"),
            Path(".github/workflows/scripts/patch_registry_for_semver.sh"),
        )
    ):
        return set(packages)

    roots_by_depth = sorted(
        roots.items(),
        key=lambda item: len(item[1].parts),
        reverse=True,
    )
    changed = set()

    for changed_path in changed_paths:
        absolute_path = (workspace_root / changed_path).resolve()

        for package_id, package_root in roots_by_depth:
            try:
                relative_path = absolute_path.relative_to(package_root)
            except ValueError:
                continue

            if (
                relative_path.name == "Cargo.toml"
                or relative_path == Path("build.rs")
                or relative_path.suffix == ".rs"
            ):
                changed.add(package_id)
            break

    return changed


def affected_publishable_packages(metadata, changed_files=None, check_all=False):
    packages, _, reverse_dependencies = package_graph(metadata)
    if check_all:
        directly_changed = set(packages)
    else:
        directly_changed = directly_changed_packages(metadata, changed_files or [])

    seen = set(directly_changed)
    pending = set(directly_changed)
    while pending:
        next_pending = {
            dependent_id
            for package_id in pending
            for dependent_id in reverse_dependencies[package_id]
            if dependent_id not in seen
        }
        seen.update(next_pending)
        pending = next_pending

    dependency_counts = {package_id: 0 for package_id in seen}
    for dependency_id in seen:
        for dependent_id in reverse_dependencies[dependency_id]:
            if dependent_id in seen:
                dependency_counts[dependent_id] += 1

    ordered = []
    ready = {
        package_id
        for package_id, count in dependency_counts.items()
        if count == 0
    }
    while ready:
        package_id = min(ready, key=lambda item: packages[item]["name"])
        ready.remove(package_id)
        ordered.append(package_id)

        for dependent_id in reverse_dependencies[package_id]:
            if dependent_id not in dependency_counts:
                continue
            dependency_counts[dependent_id] -= 1
            if dependency_counts[dependent_id] == 0:
                ready.add(dependent_id)

    if len(ordered) != len(seen):
        remaining = seen.difference(ordered)
        ordered.extend(sorted(remaining, key=lambda item: packages[item]["name"]))

    return [
        packages[package_id]["name"]
        for package_id in ordered
        if is_publishable(packages[package_id])
        and packages[package_id]["name"] not in SEMVER_ENFORCEMENT_EXCLUSIONS
    ]


def git_common_dependents(metadata, lock):
    """Return the workspace package names whose library build reaches Common from git.

    cargo-semver-checks builds each crate without the root `[patch.crates-io]`,
    so it takes Common from crates.io, and a crate that needs Common API from
    git fails to build there. Dev-dependencies don't count, since only the
    library is built. Optional ones do, even when off by default. The set is
    empty once Common comes from crates.io again.
    """
    entries = lock["package"]
    entries_by_name = {}
    for entry in entries:
        entries_by_name.setdefault(entry["name"], []).append(entry)

    def lock_key(entry):
        return entry["name"], entry["version"], entry.get("source")

    def resolve(dependency):
        # Cargo.lock adds the version and then the source only when the name
        # alone would be ambiguous.
        name, *rest = dependency.split(" ", 2)
        candidates = entries_by_name[name]
        if rest:
            candidates = [entry for entry in candidates if entry["version"] == rest[0]]
        if len(rest) == 2:
            candidates = [entry for entry in candidates if entry.get("source") == rest[1].strip("()")]
        (entry,) = candidates
        return lock_key(entry)

    workspace_ids = set(metadata["workspace_members"])
    library_dependencies = {
        package["name"]: {
            dependency["name"]
            for dependency in package["dependencies"]
            if dependency.get("kind") != "dev"
        }
        for package in metadata["packages"]
        if package["id"] in workspace_ids
    }

    # Cargo.lock lists dev-dependencies only for workspace packages.
    dependents = {}
    for entry in entries:
        kept = library_dependencies.get(entry["name"]) if entry.get("source") is None else None
        for dependency in entry.get("dependencies", []):
            key = resolve(dependency)
            if kept is None or key[0] in kept:
                dependents.setdefault(key, set()).add(lock_key(entry))

    pending = [
        lock_key(entry)
        for entry in entries
        if COMMON_GIT_SOURCE.match(entry.get("source", ""))
    ]
    reached = set(pending)
    while pending:
        for dependent in dependents.get(pending.pop(), ()):
            if dependent not in reached:
                reached.add(dependent)
                pending.append(dependent)

    return {name for name, _, source in reached if source is None}


def command_output(command, cwd):
    return subprocess.run(
        command,
        cwd=cwd,
        check=True,
        text=True,
        stdout=subprocess.PIPE,
    ).stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument(
        "--all",
        action="store_true",
        help="list every publishable workspace crate",
    )
    selection.add_argument("--base", help="base Git revision")
    parser.add_argument("--head", default="HEAD", help="head Git revision")
    args = parser.parse_args()

    if args.head != "HEAD" and args.base is None:
        parser.error("--head requires --base")

    repo_root = Path(__file__).resolve().parents[3]
    metadata = json.loads(
        command_output(
            [
                "cargo",
                "metadata",
                "--format-version",
                "1",
                "--no-deps",
                "--locked",
            ],
            repo_root,
        )
    )

    changed_files = None
    if not args.all:
        changed_files = command_output(
            [
                "git",
                "diff",
                "--name-only",
                "--diff-filter=ACMRDTUXB",
                args.base,
                args.head,
                "--",
            ],
            repo_root,
        ).splitlines()

    packages = affected_publishable_packages(
        metadata,
        changed_files=changed_files,
        check_all=args.all,
    )
    lock = tomllib.loads((repo_root / "Cargo.lock").read_text())
    on_git_common = git_common_dependents(metadata, lock)
    skipped = [package for package in packages if package in on_git_common]
    if skipped:
        print(
            "::notice::Skipping semver checks for crates that build on Common from git, "
            f"until a Common release replaces the pin: {', '.join(skipped)}",
            file=sys.stderr,
        )
    packages = [package for package in packages if package not in on_git_common]
    sys.stdout.write("".join(f"{package}\n" for package in packages))


if __name__ == "__main__":
    main()
