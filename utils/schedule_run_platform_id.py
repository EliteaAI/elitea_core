"""Migration statements of the platform run id column of entity_schedule_runs (#7989)."""

# `pid` is an integer from the project list, never user text
PLATFORM_RUN_ID_STATEMENTS = (
    "ALTER TABLE p_{pid}.entity_schedule_runs ADD COLUMN IF NOT EXISTS platform_run_id VARCHAR(64) NULL",
    "CREATE UNIQUE INDEX IF NOT EXISTS uq_entity_schedule_runs_platform_run_id ON p_{pid}.entity_schedule_runs "
    "(platform_run_id) WHERE platform_run_id IS NOT NULL",
)
