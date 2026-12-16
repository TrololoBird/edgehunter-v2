# CI contract for automated contributors

A green run is evidence for one SHA and its tested base, not for an older
commit or the deployment. Never turn a reproducible failure green by weakening
the expectation, skipping the step, or raising a threshold.

- **On PR:** the functional matrix, security jobs and Chromium chart smoke.
  Read the failing step and its log first. Reproduce at the exact SHA; send the
  changed file, reproducer, result and unverified risk in the PR review.
- **Durable behavioral evidence:** the Course test compares closed market
  prefixes with the same decision clock on a longer recording. It tests zones
  and bias, not every strategy admission path. The SQLite test restores a
  compressed hot backup of an isolated database using the real schema; it
  does not read production state or test the systemd timer.
- **Browser evidence:** recorded public OHLCV only (an EdgeHunter API capture
  of Binance market candles on 2026-12-16 UTC; no positions, orders, tokens
  or account records). The Chromium job opens the real frontend, asserts
  chart text/canvas on desktop and mobile, changes TF and archives screenshots.
  It does not claim live Binance or VPS acceptance.
- **Reduce duplicate work:** cancel superseded PR runs. Keep reusable dependency
  downloads cached by lock/constraints, not by live data or whole environments.
  Keep the UI, core and security jobs independent so any green subset cannot
  hide a failed check. Make Actions summaries and artifacts actionable before
  adding another overlapping scanner.
- **Merge/deploy:** require stable named GitHub Actions checks from their
  trusted sources and an up-to-date merge base, then enable squash auto-merge
  if the repo settings and existing deployment flow support it. Do not assume
  the protection exists just because a workflow reports green. Keep CI
  read-only, pinned, without production credentials or auto-approval. Review
  workflow/CI policy changes before enabling automated writes. Use a merge
  queue only if concurrent PRs justify it and workflows handle its events.
  Deploy only via the production runbook after backup and runtime checks.
