"""Schema entry point for recovery tests. Does not submit work or open an engine client."""

from workflow_ipc.database import Database
from workflow_ipc.migrations import migrate_all

from dagster_workflow_engines.core import BINDINGS_SCHEMA
from dagster_workflow_engines.messages import CONTROL_SCHEMA
from dagster_workflow_engines.triggers import TRIGGER_SCHEMA

PERSISTENCE_SCHEMAS = (BINDINGS_SCHEMA, CONTROL_SCHEMA, TRIGGER_SCHEMA)


def migrate_persistence(database: Database) -> dict[str, int]:
    """Upgrade bindings, control replies, and trigger requests."""
    return migrate_all(database, PERSISTENCE_SCHEMAS)
