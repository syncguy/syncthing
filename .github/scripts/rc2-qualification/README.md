# RC2 Qualification scripts

The workflow defines runner selection, matrix, environment, timeouts, step dependencies and evidence upload. All executable checks live here. Run scripts from the repository root with the environment declared by the corresponding workflow step. Bash scripts preserve fail-fast and pipefail behavior; PowerShell scripts retain explicit native exit checks. The package jobs use Git configuration environment variables for exact line endings, before checkout.

The shared directory test takes `d3|audit` and `0|1`; the audit risk script takes the existing `RISK` environment variable. All other entrypoints are named after their purpose. The instrumentation and cost jobs remain isolated. Rolling R uses the same RC2 run: its Active OFF coverage is already in Stage 10, and the remaining TCP, fault/race and Windows checks run conditionally on matching changed paths or the manual rolling_r input. Its TCP checks reuse the exact Stage 10 O/R binaries. Unknown push history triggers full qualification. Existing Python harnesses and fixtures in the parent directory are retained.

Reference: green qualification on 847aa47fd4c1779cbe487cb4d3bde7158d357eeb. This extraction changes CI only; no test coverage is intentionally removed.
