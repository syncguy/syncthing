#!/usr/bin/env python3
"""Decide whether extended Rolling R checks are required; fail closed to full coverage."""
import json
import os
import re
import subprocess

PATTERNS = [
    ".github/workflows/rc2-qualification.yaml",
    ".github/scripts/rc2-qualification/**",
    ".github/scripts/rc2-stage11-*",
    "lib/model/rc2_stage10_windows_test.go",
    "lib/model/rc2_stage11_cost_test.go",
    "internal/db/sqlite/rc2_stage11_cost_test.go",
    "gui/default/syncthing/transfer/neededFilesModalView.html",
    "gui/default/syncthing/core/tooltipDirective.js",
    "gui/default/syncthing/folder/editFolderModalView.html",
    ".github/scripts/rolling-r-*",
    "lib/model/progressemitter*.go",
    "lib/model/devicedownloadstate*.go",
    "lib/model/sentdownloadstate.go",
    "lib/model/model.go",
    "lib/model/rollingdiagnostic.go",
    "lib/model/rollingcoordinator*.go",
    "lib/model/rollingpipeline*.go",
    "lib/model/rollingpolicy*.go",
    "lib/model/queue.go",
    "lib/config/optionsconfiguration.go",
    "lib/config/folderconfiguration.go",
    "lib/config/config_test.go",
    "gui/default/syncthing/settings/advancedSettingsModalView.html",
    "gui/default/syncthing/core/syncthingController.js",
    "lib/model/rollingtarget.go",
    "lib/model/sharedpullerstate*.go",
    "lib/model/metrics.go",
    "lib/model/indexreceipt*.go",
    "lib/model/rollingfinder*.go",
    "lib/weakhash/*.go",
    "lib/model/install_recovery*.go",
    "lib/model/install_dependency*.go",
    "lib/model/rename_guard*.go",
    "lib/model/folder.go",
    "lib/versioner/*.go",
    "lib/osutil/*.go",
    "lib/fs/*.go",
    "lib/model/rename_coordination*.go",
    "lib/model/folder_sendrecv.go",
    "lib/model/rename_verified_fallback_test.go"
]

def matches(path):
    for pattern in PATTERNS:
        regex = re.escape(pattern).replace(r"\*\*", "\x01").replace(r"\*", "[^/]*").replace("\x01", ".*")
        if re.fullmatch(regex, path):
            return True
    return False

def required():
    if os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch":
        return os.environ.get("RC2_EXTENDED", "true").lower() != "false"
    try:
        with open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8") as stream:
            event = json.load(stream)
        before, after = event["before"], os.environ["GITHUB_SHA"]
        if not re.fullmatch(r"[0-9a-f]{40}", before) or before == "0" * 40:
            return True
        # --no-renames considers both old and new paths on a rename.
        diff = subprocess.check_output(["git", "diff", "--no-renames", "--name-only", "-z", before, after, "--"])
        paths = [p.decode("utf-8", errors="surrogateescape") for p in diff.split(b"\0") if p]
        return any(matches(p) for p in paths)
    except (OSError, KeyError, ValueError, subprocess.CalledProcessError) as exc:
        print("Cannot establish changed paths; running full qualification:", exc)
        return True

if __name__ == "__main__":
    value = str(required()).lower()
    print("Rolling R extended qualification required:", value)
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as stream:
        stream.write("required=" + value + "\n")
