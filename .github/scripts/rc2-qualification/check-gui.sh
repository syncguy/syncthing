#!/usr/bin/env bash
# Run from the repository root.
set -e

node --check gui/default/syncthing/core/syncthingController.js
node .github/scripts/rc2-qualification/check-progress.cjs
python3 .github/scripts/rc2-qualification/check-translations.py
