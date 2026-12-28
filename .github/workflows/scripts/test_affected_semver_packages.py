#!/usr/bin/env python3
"""Tests for affected_semver_packages.py."""

import tempfile
import unittest
from pathlib import Path

import affected_semver_packages


class AffectedSemverPackagesTest(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name).resolve()

    def tearDown(self):
        self.temporary_directory.cleanup()

    def package(self, name, *, publish=None, dependencies=None):
        package_root = self.root / name
        package = {
            "id": name,
            "name": name,
            "manifest_path": str(package_root / "Cargo.toml"),
            "dependencies": dependencies or [],
        }
        if publish is not None:
            package["publish"] = publish
        return package

    def dependency(self, name, *, kind=None):
        return {
            "name": name,
            "kind": kind,
            "path": str(self.root / name),
        }

    def metadata(self, packages):
        return {
            "workspace_root": str(self.root),
            "workspace_members": [package["id"] for package in packages],
            "packages": packages,
        }

    def test_includes_publishable_reverse_dependencies(self):
        packages = [
            self.package("base"),
            self.package(
                "dependent",
                dependencies=[self.dependency("base")],
            ),
            self.package(
                "transitive",
                dependencies=[self.dependency("dependent", kind="build")],
            ),
            self.package(
                "dev-only",
                dependencies=[self.dependency("base", kind="dev")],
            ),
            self.package(
                "private-middle",
                publish=[],
                dependencies=[self.dependency("base")],
            ),
            self.package(
                "public-after-private",
                dependencies=[self.dependency("private-middle")],
            ),
        ]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=["base/src/lib.rs"],
        )

        self.assertEqual(
            affected,
            ["base", "dependent", "public-after-private", "transitive"],
        )

    def test_root_manifest_selects_every_publishable_package(self):
        packages = [
            self.package("z-last"),
            self.package("a-first"),
            self.package("private", publish=[]),
        ]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=["Cargo.toml"],
        )

        self.assertEqual(affected, ["a-first", "z-last"])

    def test_ignores_lockfiles_and_non_rust_package_files(self):
        packages = [self.package("base")]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=["Cargo.lock", "base/README.md"],
        )

        self.assertEqual(affected, [])

    def test_registry_patch_selects_every_publishable_library(self):
        packages = [
            self.package("zakura-rpc"),
            self.package("zakura-network"),
            self.package("private", publish=[]),
            self.package("zakura"),
            self.package("zakura-header-chain"),
        ]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=[".github/workflows/scripts/patch_registry_for_semver.sh"],
        )

        self.assertEqual(affected, ["zakura-header-chain", "zakura-network", "zakura-rpc"])

    def test_package_manifest_selects_that_package(self):
        registry_dependency = {
            "name": "registry-package",
            "kind": None,
        }
        packages = [
            self.package("base", dependencies=[registry_dependency]),
            self.package("other"),
        ]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=["base/Cargo.toml"],
        )

        self.assertEqual(affected, ["base"])

    def test_checks_header_chain_and_its_dependents(self):
        packages = [
            self.package("zakura-header-chain"),
            self.package(
                "dependent",
                dependencies=[self.dependency("zakura-header-chain")],
            ),
        ]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=["zakura-header-chain/src/lib.rs"],
        )

        self.assertEqual(affected, ["zakura-header-chain", "dependent"])

    def test_excludes_quic_but_checks_its_dependents(self):
        packages = [
            self.package("zakura-quic"),
            self.package("zakura-network", dependencies=[self.dependency("zakura-quic")]),
        ]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=["zakura-quic/src/key.rs"],
        )

        self.assertEqual(affected, ["zakura-network"])

    def test_new_mmr_crate_still_selects_its_dependents(self):
        packages = [
            self.package("zakura-mmr-tree"),
            self.package(
                "zakura-chain",
                dependencies=[self.dependency("zakura-mmr-tree")],
            ),
        ]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=["zakura-mmr-tree/src/tree.rs"],
        )

        self.assertEqual(affected, ["zakura-chain"])

    def test_excludes_zakura_node_package_from_semver_enforcement(self):
        packages = [
            self.package("library"),
            self.package(
                "zakura",
                dependencies=[self.dependency("library")],
            ),
        ]

        affected = affected_semver_packages.affected_publishable_packages(
            self.metadata(packages),
            changed_files=["library/src/lib.rs", "zakura/src/main.rs"],
        )

        self.assertEqual(affected, ["library"])

    def test_finds_library_dependents_of_git_common(self):
        git_source = "git+https://github.com/zakura-core/common?rev=abc#abc"
        registry_source = "registry+https://github.com/rust-lang/crates.io-index"
        packages = [
            self.package("zakura-chain", dependencies=[{"name": "zakura-protocol", "kind": None}]),
            self.package("zakura-rpc", dependencies=[self.dependency("zakura-chain")]),
            self.package("zakura-utils", dependencies=[self.dependency("zakura-chain", kind="dev")]),
            self.package("zakura-test", dependencies=[{"name": "zakura-protocol", "kind": None}]),
        ]
        lock = {
            "package": [
                {"name": "zakura-protocol", "version": "7.0.0", "source": git_source},
                {"name": "zakura-protocol", "version": "6.0.0", "source": registry_source},
                {"name": "zakura-chain", "version": "1.0.0", "dependencies": ["zakura-protocol 7.0.0"]},
                {"name": "zakura-rpc", "version": "1.0.0", "dependencies": ["zakura-chain"]},
                {"name": "zakura-utils", "version": "1.0.0", "dependencies": ["zakura-chain"]},
                {"name": "zakura-test", "version": "1.0.0", "dependencies": ["zakura-protocol 6.0.0"]},
            ]
        }

        dependents = affected_semver_packages.git_common_dependents(self.metadata(packages), lock)

        self.assertEqual(dependents, {"zakura-chain", "zakura-rpc"})

    def test_common_git_source_matches_only_the_common_repository(self):
        for repository, expected in [
            ("common.git?rev=abc#abc", True),
            ("common#abc", True),
            ("common.git", True),
            ("common-fork?rev=abc#abc", False),
            ("common.git-mirror#abc", False),
        ]:
            with self.subTest(repository=repository):
                source = f"git+https://github.com/zakura-core/{repository}"
                self.assertEqual(bool(affected_semver_packages.COMMON_GIT_SOURCE.match(source)), expected)


if __name__ == "__main__":
    unittest.main()
