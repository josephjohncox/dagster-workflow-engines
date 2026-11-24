# Acceptance command output

These compact logs were recovered from the read-only validation run. They
contain real pytest output, not reconstructed results. Both complete
PostgreSQL/Temporal matrices used the same disposable verify-full database,
with the isolated DBOS run between them. The local mise task explicitly used
DBOS/SQLite and excluded PostgreSQL markers.

The model-gateway DNS failure occurred after these commands finished and before
the validation agent delivered its final prose report. Parent independently
verified unchanged tracked/untracked source fingerprints and performed the
remaining lock/build checks. See [the evidence matrix](../hardening-evidence.md)
for requirements, expected skip coverage, assumptions and actual-checkout audit.

These files record the initial hardening acceptance. `source-manifest.json` is
its publication-time source/configuration snapshot, not a rolling manifest of
later commits. New tests and CI results do not retroactively change those logs;
consult the repository's Actions runs for current continuous-check results.
