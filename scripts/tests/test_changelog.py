import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock


SCRIPT = Path(__file__).parents[1] / "changelog.py"
SPEC = importlib.util.spec_from_file_location("zakura_changelog", SCRIPT)
assert SPEC and SPEC.loader
changelog = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = changelog
SPEC.loader.exec_module(changelog)


CHANGELOG = """# Changelog

## [Unreleased]

## [{version}] - 2026-07-20

- Previous release.
"""


class ChangelogTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        (self.root / "docs" / "changelog" / "unreleased").mkdir(parents=True)
        (self.root / "docs" / "changelog" / "unreleased" / "README.md").write_text("# Fragments\n")
        (self.root / "CHANGELOG.md").write_text(CHANGELOG.format(version="1.0.0"))

    def tearDown(self):
        self.temporary_directory.cleanup()

    def test_parses_multi_category_fragment(self):
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text(
            "## Fixed\n\n- Fixed a bug.\n\n## Added\n\n- Added a feature.\n"
        )

        fragment = changelog.load_fragments(self.root)[0]

        self.assertEqual(fragment.entries["Fixed"], "- Fixed a bug.")
        self.assertEqual(fragment.entries["Added"], "- Added a feature.")

    def test_requires_reason_for_no_changelog_fragment(self):
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text("<!-- changelog: none -->\n<!-- not a reason -->\n")

        with self.assertRaisesRegex(changelog.ChangelogError, "explain why"):
            changelog.load_fragments(self.root)

    def test_accepts_no_changelog_fragment_with_reason(self):
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text("<!-- changelog: none -->\n\nThis PR only changes tests.\n")

        fragment = changelog.load_fragments(self.root)[0]

        self.assertEqual(fragment.entries, {})

    def test_rejects_fragment_without_pull_request_number(self):
        path = self.root / "docs" / "changelog" / "unreleased" / "my-change.md"
        path.write_text("## Fixed\n\n- Fixed a bug.\n")

        with self.assertRaisesRegex(changelog.ChangelogError, "pull request number"):
            changelog.load_fragments(self.root)

    def test_rejects_nested_fragment_directory(self):
        (self.root / "docs" / "changelog" / "unreleased" / "123").mkdir()

        with self.assertRaisesRegex(changelog.ChangelogError, "Markdown files"):
            changelog.load_fragments(self.root)

    def test_pull_request_owns_its_numbered_fragment(self):
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text("<!-- changelog: none -->\n\nThis PR only changes tests.\n")

        with mock.patch.object(
            changelog,
            "run_git",
            return_value="A\tdocs/changelog/unreleased/123.md\n",
        ) as run_git:
            changelog.check_pull_request(self.root, "base", "head", "123", False, False)

        run_git.assert_called_once_with(
            self.root,
            ["diff", "--name-status", "--find-renames=100%", "base...head"],
        )

    def test_pull_request_cannot_delete_another_fragment(self):
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text("<!-- changelog: none -->\n\nThis PR only changes tests.\n")

        with mock.patch.object(
            changelog,
            "run_git",
            return_value=(
                "A\tdocs/changelog/unreleased/123.md\nD\tdocs/changelog/unreleased/122.md\n"
            ),
        ):
            with self.assertRaisesRegex(changelog.ChangelogError, "unexpected"):
                changelog.check_pull_request(
                    self.root, "base", "head", "123", False, False
                )

    def test_revert_may_delete_the_fragment_its_reverted_commit_added(self):
        """A revert of an unreleased PR takes that PR's fragment with it."""
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text("<!-- changelog: none -->\n\nThis PR reverts PR 122.\n")
        reverted = "a" * 40

        with mock.patch.object(
            changelog,
            "run_git",
            side_effect=[
                "A\tdocs/changelog/unreleased/123.md\n"
                "D\tdocs/changelog/unreleased/122.md\n"
                "M\tzakura-chain/src/lib.rs\n",
                f'Revert "feat: add a thing"\n\nThis reverts commit {reverted}.\n',
                "docs/changelog/unreleased/122.md\n",
            ],
        ) as run_git:
            changelog.check_pull_request(self.root, "base", "head", "123", False, False)

        run_git.assert_has_calls(
            [
                mock.call(self.root, ["log", "--format=%B", "base..head"]),
                mock.call(
                    self.root,
                    [
                        "diff-tree",
                        "--no-commit-id",
                        "--name-only",
                        "-r",
                        "--diff-filter=A",
                        reverted,
                        "--",
                        "docs/changelog/unreleased",
                    ],
                ),
            ]
        )

    def test_revert_cannot_delete_a_fragment_its_reverted_commit_did_not_add(self):
        """Only the reverted commit's own fragments may go."""
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text("<!-- changelog: none -->\n\nThis PR reverts PR 122.\n")

        with mock.patch.object(
            changelog,
            "run_git",
            side_effect=[
                "A\tdocs/changelog/unreleased/123.md\n"
                "D\tdocs/changelog/unreleased/121.md\n",
                f"This reverts commit {'a' * 40}.\n",
                "docs/changelog/unreleased/122.md\n",
            ],
        ):
            with self.assertRaisesRegex(changelog.ChangelogError, "unexpected.*121.md"):
                changelog.check_pull_request(
                    self.root, "base", "head", "123", False, False
                )

    def test_revert_cannot_edit_the_fragment_its_reverted_commit_added(self):
        """The exemption covers deletion only, so no revert lookup runs."""
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text("<!-- changelog: none -->\n\nThis PR reverts PR 122.\n")

        with mock.patch.object(
            changelog,
            "run_git",
            return_value=(
                "A\tdocs/changelog/unreleased/123.md\nM\tdocs/changelog/unreleased/122.md\n"
            ),
        ) as run_git:
            with self.assertRaisesRegex(changelog.ChangelogError, "unexpected.*122.md"):
                changelog.check_pull_request(
                    self.root, "base", "head", "123", False, False
                )
        run_git.assert_called_once()

    def test_pull_request_may_move_fragments_without_content_changes(self):
        with mock.patch.object(
            changelog,
            "run_git",
            return_value=(
                "R100\told-fragments/122.md\tdocs/changelog/unreleased/122.md\n"
                "R100\told-fragments/README.md\tdocs/changelog/unreleased/README.md\n"
            ),
        ):
            changelog.check_pull_request(self.root, "base", "head", "123", False, False)

    def test_renamed_rust_file_still_requires_fragment(self):
        with mock.patch.object(
            changelog,
            "run_git",
            return_value="R100\tzakura-chain/src/old.rs\tzakura-chain/src/new.rs\n",
        ):
            with self.assertRaisesRegex(changelog.ChangelogError, "add .*123.md"):
                changelog.check_pull_request(
                    self.root, "base", "head", "123", False, False
                )

    def test_rust_pull_request_requires_fragment(self):
        with mock.patch.object(
            changelog,
            "run_git",
            return_value="M\tzakura-chain/src/lib.rs\n",
        ):
            with self.assertRaisesRegex(changelog.ChangelogError, "add .*123.md"):
                changelog.check_pull_request(
                    self.root, "base", "head", "123", False, False
                )

    def test_cargo_toml_pull_request_requires_fragment(self):
        with mock.patch.object(
            changelog,
            "run_git",
            return_value="M\tzakura-chain/Cargo.toml\n",
        ):
            with self.assertRaisesRegex(changelog.ChangelogError, "add .*123.md"):
                changelog.check_pull_request(
                    self.root, "base", "head", "123", False, False
                )

    def test_non_rust_pull_request_does_not_require_fragment(self):
        with mock.patch.object(
            changelog,
            "run_git",
            return_value="M\t.github/workflows/changelog.yml\nM\tCargo.lock\n",
        ):
            changelog.check_pull_request(
                self.root, "base", "head", "123", False, False
            )

    def test_release_versions_root_changelog_and_consumes_fragments(self):
        path = self.root / "docs" / "changelog" / "unreleased" / "123.md"
        path.write_text(
            "## Fixed\n\n- Fixed a bug.\n\n## Added\n\n- Added a feature.\n"
        )

        writes, removals = changelog.release_plan(self.root, "v1.1.0", "2026-07-21")
        for target, rendered in writes.items():
            target.write_text(rendered)
        for target in removals:
            target.unlink()

        self.assertIn(
            "## [1.1.0] - 2026-07-21\n\n### Added",
            (self.root / "CHANGELOG.md").read_text(),
        )
        self.assertIn(
            "### Fixed\n\n- Fixed a bug.",
            (self.root / "CHANGELOG.md").read_text(),
        )
        self.assertFalse(path.exists())

        writes, removals = changelog.release_plan(self.root, "v1.1.0", "2026-07-22")
        self.assertEqual(writes, {})
        self.assertEqual(removals, [])

    def test_release_rejects_new_version_without_changelog_entries(self):
        with self.assertRaisesRegex(changelog.ChangelogError, "Unreleased is empty"):
            changelog.release_plan(self.root, "v1.1.0", "2026-07-21")

    def test_empty_release_candidate_keeps_the_previous_release(self):
        path = self.root / "CHANGELOG.md"
        previous = path.read_text()

        writes, removals = changelog.release_plan(self.root, "v1.1.0-rc0", "2026-07-21")
        self.assertEqual(
            writes[path],
            previous.replace(
                "## [1.0.0]", "## [1.1.0-rc0] - 2026-07-21\n\n## [1.0.0]"
            ),
        )
        self.assertEqual(removals, [])

        path.write_text(writes[path])
        self.assertEqual(
            changelog.release_plan(self.root, "v1.1.0-rc0", "2026-07-22"), ({}, [])
        )

    def test_release_retargets_unpublished_version_without_new_entries(self):
        with mock.patch.object(changelog, "ensure_retargetable") as safety_check:
            writes, removals = changelog.release_plan(
                self.root,
                "v1.1.0-rc0",
                "2026-07-21",
                retarget_latest=True,
            )

        rendered = writes[self.root / "CHANGELOG.md"]
        safety_check.assert_called_once_with(
            self.root,
            "1.0.0",
            changelog.CANONICAL_TAG_REMOTE,
        )
        self.assertIn("## [1.1.0-rc0] - 2026-07-21", rendered)
        self.assertNotIn("## [1.0.0]", rendered)
        self.assertIn("- Previous release.", rendered)
        self.assertEqual(removals, [])

    def test_retarget_rejects_shallow_repository(self):
        with mock.patch.object(changelog, "run_git", return_value="true\n"):
            with self.assertRaisesRegex(changelog.ChangelogError, "shallow"):
                changelog.ensure_retargetable(self.root, "1.0.0", "origin")

    def test_retarget_rejects_remote_tag(self):
        with (
            mock.patch.object(changelog, "run_git", return_value="false\n"),
            mock.patch.object(changelog, "git_ref_exists", return_value=False),
            mock.patch.object(changelog, "git_remote_ref_exists", return_value=True),
        ):
            with self.assertRaisesRegex(changelog.ChangelogError, "tag .* exists"):
                changelog.ensure_retargetable(self.root, "1.0.0", "origin")

    def test_retarget_rejects_local_tag(self):
        with (
            mock.patch.object(changelog, "run_git", return_value="false\n"),
            mock.patch.object(changelog, "git_ref_exists", return_value=True),
            mock.patch.object(changelog, "git_remote_ref_exists") as remote_check,
        ):
            with self.assertRaisesRegex(changelog.ChangelogError, "tag .* exists"):
                changelog.ensure_retargetable(self.root, "1.0.0", "origin")
        remote_check.assert_not_called()

    def test_stable_release_combines_and_removes_release_candidates(self):
        first = self.root / "docs" / "changelog" / "unreleased" / "101.md"
        first.write_text("## Added\n\n- Added the first feature.\n")

        writes, removals = changelog.release_plan(self.root, "v1.1.0-rc1", "2026-07-21")
        for target, rendered in writes.items():
            target.write_text(rendered)
        for target in removals:
            target.unlink()

        second = self.root / "docs" / "changelog" / "unreleased" / "102.md"
        second.write_text("## Added\n\n- Added the second feature.\n")

        writes, removals = changelog.release_plan(self.root, "v1.1.0-rc2", "2026-07-22")
        for target, rendered in writes.items():
            target.write_text(rendered)
        for target in removals:
            target.unlink()

        writes, removals = changelog.release_plan(self.root, "v1.1.0", "2026-07-23")

        self.assertEqual(removals, [])
        rendered = writes[self.root / "CHANGELOG.md"]
        self.assertIn("## [1.1.0] - 2026-07-23", rendered)
        self.assertIn("- Added the first feature.", rendered)
        self.assertIn("- Added the second feature.", rendered)
        self.assertLess(
            rendered.index("- Added the first feature."),
            rendered.index("- Added the second feature."),
        )
        self.assertNotIn("## [1.1.0-rc1]", rendered)
        self.assertNotIn("## [1.1.0-rc2]", rendered)

    def test_stable_release_appends_changes_made_after_release_candidates(self):
        path = self.root / "CHANGELOG.md"
        path.write_text(
            """# Changelog

## [Unreleased]

### Added

- Added after the release candidates.

## [1.1.0-rc2] - 2026-07-22

### Added

- Added in the second release candidate.

## [1.1.0-rc1] - 2026-07-21

### Added

- Added in the first release candidate.

## [1.0.0] - 2026-07-20

- Previous release.
"""
        )

        writes, _ = changelog.release_plan(self.root, "v1.1.0", "2026-07-23")
        rendered = writes[path]

        first = rendered.index("- Added in the first release candidate.")
        second = rendered.index("- Added in the second release candidate.")
        after = rendered.index("- Added after the release candidates.")
        self.assertLess(first, second)
        self.assertLess(second, after)

    def test_release_rejects_current_version_with_unreleased_entries(self):
        path = self.root / "CHANGELOG.md"
        path.write_text(
            path.read_text().replace(
                "## [Unreleased]\n",
                "## [Unreleased]\n\n### Fixed\n\n- Fixed a bug.\n",
            )
        )

        with self.assertRaisesRegex(changelog.ChangelogError, "already exists"):
            changelog.release_plan(self.root, "v1.0.0", "2026-07-21")

    def test_release_rejects_invalid_date(self):
        with self.assertRaisesRegex(changelog.ChangelogError, "YYYY-MM-DD"):
            changelog.release_plan(self.root, "v1.1.0", "2026-02-30")


if __name__ == "__main__":
    unittest.main()
