#!/usr/bin/env python3
"""Regression checks for the build provenance collector (disposable Git repo)."""
import hashlib
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("build-provenance.py").resolve()


class BuildProvenanceTest(unittest.TestCase):
    def test_clean_generated_and_tracked_changes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp) / "repo"
            root.mkdir()
            output = pathlib.Path(temp) / "reports"

            def git(*args):
                return subprocess.check_output(["git", *args], cwd=root)

            git("init", "-q")
            git("config", "user.name", "Build provenance test")
            git("config", "user.email", "build-provenance@example.invalid")
            git("config", "commit.gpgsign", "false")
            (root / ".gitignore").write_text("*.syso\n", encoding="utf-8")
            tracked = root / "tracked.txt"
            tracked.write_text("original\n", encoding="utf-8")
            git("add", ".gitignore", "tracked.txt")
            git("commit", "-qm", "fixture")

            def collect(stage, expected=0, dest=output):
                result = subprocess.run(
                    [sys.executable, str(SCRIPT), stage, str(dest)],
                    cwd=root, capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, expected == 0,
                                 result.stdout + result.stderr)
                return result

            collect("checkout")
            initial = json.loads((output / "checkout.json").read_text())
            self.assertEqual(initial["revision"], git("rev-parse", "HEAD").decode().strip())
            self.assertEqual(initial["gitStatusPorcelain"], [])
            self.assertEqual(initial["generatedFiles"], [])

            (root / "generated.txt").write_bytes(b"data")
            (root / "resource.syso").write_bytes(b"resource")
            collect("compile")
            compiled = json.loads((output / "compile.json").read_text())
            entries = {x["path"]: x for x in compiled["generatedFiles"]}
            self.assertEqual(entries["generated.txt"]["category"], "untracked")
            self.assertEqual(entries["resource.syso"]["category"], "ignored")
            self.assertEqual(entries["resource.syso"]["sha256"],
                             hashlib.sha256(b"resource").hexdigest())
            self.assertIn("?? generated.txt", compiled["gitStatusPorcelain"])
            self.assertEqual(compiled["trackedChanges"], [])

            collect("checkout", expected=1)
            collect("before-build", expected=1, dest=root / "forbidden")
            self.assertFalse((root / "forbidden").exists())

            tracked.write_text("changed\n", encoding="utf-8")
            collect("after-build", expected=1)
            failed = json.loads((output / "after-build.json").read_text())
            self.assertTrue(any("tracked.txt" in s for s in failed["trackedChanges"]))


if __name__ == "__main__":
    unittest.main()
