# GitHub findings: EdgeHunter v2, 2026-12-16

Baseline: [main 71418bc](https://github.com/TrololoBird/edgehunter-v2/commit/71418bc73eb9714221585928b1eab70e3e7c1422).
Inspected GitHub history metadata (1,061 commits), the 77 visible workflow
runs on main, and failed steps for all 61 failed runs. This is not a
line-by-line review of 1,061 commits or an audit of the production VPS.

## Current baseline versus history

- Current push checks pass: [CI](https://github.com/TrololoBird/edgehunter-v2/actions/runs/49874480818)
  (140 tests on both Python versions), [Security](https://github.com/TrololoBird/edgehunter-v2/actions/runs/49874480705),
  and [actual Chromium](https://github.com/TrololoBird/edgehunter-v2/actions/runs/49874480749).
- The separate Sonar status for main is [red](https://github.com/TrololoBird/edgehunter-v2/runs/153694211409)
  (reliability C, security E), even though PR #1 passed. Sonar's main baseline
  uses a 30-day new-code definition, unlike the PR delta. The API returned
  14 open bug-type findings and 7 open vulnerability-type findings in that
  view. A scanner classification does not establish exploitability.
- 25 historical CI runs failed (13 dependency installation, 12 test execution
  when counting runs once); 36 historical Security runs failed. Some CI matrix
  runs have two failed jobs. Logs verify multiple causes, including the CCXT
  resolver conflict, the failing markout test and a recorded SQLite I/O
  failure. Security logs distinguish dependency advisories from Bandit source
  findings. Historical statuses remain part of the record; no history rewrites.
- GitHub reports main unprotected and no visible ruleset. No project or
  branch-protection setting was changed here.

## Targeted remediation

- **Funnel / Sonar S5696:** a stage count from the API was used directly in
  an HTML footer. The current backend sources these counts from SQLite integer
  aggregation; untrusted influence on the value was not demonstrated. Require
  an integer and insert the footer with `textContent`. The browser regression
  test distinguishes a valid integer from an invalid string.
- **UI reliability:** handle rejected asynchronous event/poll calls instead of
  silently discarding them; add the missing accessible anomaly filter label.
- **Input and deployment:** explicitly reject non-finite configuration values
  and Hyperliquid position sizes; keep the exact-zero CVD event check unchanged
  because it is not approximate numeric comparison. Remove the redundant catch
  of a cancelled exception after a completed/non-cancelled task check. Restrict
  the uv bootstrap download and its redirects to HTTPS.
- **Needs separate evidence:** Sonar also flags operator-supplied paths in the
  Farside local CLI and Parquet permissions. The unit passes a fixed directory;
  remote control of those arguments was not demonstrated. Do not narrow paths
  or change archive modes blindly before checking operational use. Do not
  declare main green until a new post-merge Sonar result confirms it.
