# EdgeHunter CI and deployment checks

- **EdgeHunter CI gate** is the proposed required functional status check for main. It requires both Python 3.13 and 3.14 matrix legs and the frontend/shell syntax job to succeed. A failed, skipped or cancelled prerequisite is not a pass. No path filters skip PR runs. The Python workflow uses the project's constraints for the deployed stack and reports both Python versions even if one fails.
- **Dependency audit (pip-audit)** checks the installed constrained environment on PRs, pushes to main, manual runs and weekly. **Python security scan (Bandit)** runs independently and retains the previous scan scope and severity threshold. Findings or unavailable audits remain red; there are no advisory allowances or failure overrides. SonarCloud remains a separate integration. Graphify review is advisory and does not prove correctness.
- **VPS smoke** is separate: scripts/check_all.sh inspects a running EdgeHunter deployment, systemd and its SQLite data. The hosted runners do not receive VPS/broker credentials, place trades or deploy. They only run deploy/precheck.sh, which validates the startup imports and configuration contract without starting services.
- **Rollout:** verify the checks on the policy PR, then merge without bypassing unresolved checks. Once the functional check is present and green on main, configure a main ruleset with unique exact check name **EdgeHunter CI gate**, source GitHub Actions, and require the branch to be current before merging. Coordinate direct-push restrictions with the existing VPS fast-forward operation before activation. Do not loosen or override any existing required checks. Review and remediate the existing security findings and then require the two named security jobs; until then red security results must be reviewed explicitly instead of treating functional green as release approval. Do not convert existing red Sonar feedback into a pass by changing thresholds.

## Temporary JSON dependency mitigation

The PyPI release of CCXT 4.5.97 installs the affected orjson automatically. This
candidate uses the upstream CCXT commit that makes it optional (PR #31570), with
the source archive URL and SHA-256 pinned in requirements.txt. EdgeHunter uses
the separately named meteorjson package; no compatibility alias, advisory
suppression or resolver bypass is used. Replace the temporary CCXT source pin
with a tested published release containing #31570, and review the codec before
the fork's announced maintenance window ends (2027-05-31).

Recreate the deployment virtual environment from the new requirements rather
than upgrading it in place: pip does not uninstall an obsolete transitive
dependency, and CCXT prefers orjson when it remains importable. Run pip check
and verify orjson is absent before service cutover. Functional CI is not an
exchange transport or production performance acceptance test.
