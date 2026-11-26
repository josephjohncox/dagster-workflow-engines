# Artifact authority

One database registry owns one artifact directory, and one directory has one
registry. The registry id is an opaque UUID in `artifact_authority`. It is not
derived from the database URL, so password rotation and client aliases
(`postgres://` and `postgresql://`, or two spellings of the same SQLite path)
keep the same authority. The directory fence `.artifact-authority` stores that
UUID. Readers may open an unbound directory. Writers may not.

## Lock order

Every publication, retirement, and collection path that needs both locks takes
the directory flock first and the database publication lock second. Do not take
the database lock and then wait for the directory. The flock is the directory
inode, so a dry-run does not create a lock file.

Dry-run reads the fence and does not write it. A foreign fence fails the
dry-run and the real run before any artifact bytes change. A real collection of
an unbound directory may write the fence for this registry; it does not insert
registry rows for files that were already there.

## Writes

`LocalArtifactStore(root, database)` claims the root. A second database, or a
second root for the same database, raises `ValueError` before it returns a
reference. `stage_batches` and `publish` on an unmanaged store do the same when
the fence is already present.

Managed publication commits a `publishing` row before the content-addressed
name is replaced. If that file already exists and this registry has no row, the
same transaction adds an opaque `legacy:{digest}` pin. Releasing
`publication:{digest}` does not remove the legacy pin. Release
`legacy:{digest}` only when every reference that predated the registry is gone.
A crashed attempt that already inserted `publishing` is this registry's row and
does not gain a second legacy pin.

`unlinked_at` commits before `finish_retired_artifacts` unlinks. A pin after
that acknowledgement is refused. A pin is also refused when the bytes are
already gone and `unlinked_at` is still null, which is the crash window of an
older unlink-before-ack order. The refusal does not mark the digest published
and does not recreate the file. A later managed `write_table` of the same bytes
may publish them again and clears the retirement.

Garbage collection deletes a managed `published` object only when it has no
pin, no reference in this database's own tables, and no incomplete checkpoint
without recorded inputs, as far as the facts it reads show (the classification is
proved over those facts, see [verification](verification.md); the final recheck
does not take the PostgreSQL reference-table share locks that planning takes, so
a new unpinned reference registered concurrently is not covered). `publishing` rows and files this registry never
registered are not collected. Age is not ownership.

## Native history pins

DBOS and Temporal `datafusion.stage.v1` call `run_request(..., retain_history=True)`
with `history_scope="dbos"` or `history_scope="temporal"`. Each scope inserts its
own opaque `history:{scope}:{submission_key}` pin in the same transaction as the
checkpoint result update, and again before returning a cached result. Releasing
one engine's pin leaves the other. The pin is not a field on `ArtifactRef`.
Checkpoint expiration releases `checkpoint:{submission_key}` only.

A reference that lives in some other database, or in engine history this
process did not return, is still invisible. Record it with `pin_artifact` and
release that holder explicitly. This registry does not read Temporal or DBOS
history tables.
