#!/usr/bin/python3
# coding=utf-8

#   Copyright 2025 EPAM Systems
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.

""" Method """

import shutil
import time
from copy import deepcopy
from functools import partial

from pylon.core.tools import log  # pylint: disable=E0611,E0401,W0611
from pylon.core.tools import web  # pylint: disable=E0611,E0401,W0611
from tools import db, config as c  # pylint: disable=E0401

from ..models.skill import SKILL_FILE_TABLES
from ..scripts.tool_icons import download_github_repo_zip, unzip_file
from ..utils.agent_identity_schema import apply_tables, project_ids_missing_tables
from ..utils.skill_files import sweep_skill_files as sweep_project_skill_files
from ..utils.toolkit_migration import (
    run_selected_tools_migration,
    migrate_project_pipeline_instructions,
)
from ..utils.llm_migration_utils import (
    parse_migration_params,
    resolve_target_project_ids,
    validate_target_model,
    lookup_source_model_capabilities,
    build_new_llm_settings,
    migrate_application_versions,
    migrate_participant_mappings,
    parse_heal_params,
    heal_family_conflict_versions,
    heal_family_conflict_mappings,
)
from ..utils.embedding_migration_utils import (
    validate_target_embedding_model,
    migrate_toolkit_embedding_models,
)
from ..utils.trace_step_backfill_utils import parse_backfill_params, backfill_project
from ..utils.skill_publish_schema import apply_skill_run_settings_column
from ..utils.utils import get_public_project_id, make_yield_to_hub


_CHAT_TEMPLATES_DDL = """
CREATE TABLE IF NOT EXISTS p_{pid}.chat_templates (
    id SERIAL PRIMARY KEY,
    name VARCHAR(64) NOT NULL,
    participants JSONB NOT NULL DEFAULT '[]'::jsonb,
    is_default BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_chat_template_name_per_project UNIQUE (name)
)
"""


class Method:  # pylint: disable=E1101,R0903,W0201
    """
        Method Resource

        self is pointing to current Module instance

        web.method decorator takes zero or one argument: method name
        Note: web.method decorator must be the last decorator (at top)
    """

    # pylint: disable=R,W0613
    @web.method()
    def download_static_icons(self, *args, **kwargs):
        """Re-download all static icons from the GitHub icons repository. No params. Deletes and recreates icon directories."""
        log.info("Deleting stale icons")
        #
        shutil.rmtree(self.application_tool_icon_path)
        shutil.rmtree(self.default_entity_icons_path)
        #
        log.info("Recreating icon dirs")
        #
        self.application_tool_icon_path.mkdir(parents=True, exist_ok=True)
        self.default_entity_icons_path.mkdir(parents=True, exist_ok=True)
        #
        log.info("Loading static icons")
        #
        zip_path = download_github_repo_zip(
            repo_owner=self.descriptor.config.get("icons_repo_owner", "EliteaAI"),
            repo_name=self.descriptor.config.get("icons_repo_name", "elitea_static"),
            local_dir=self.descriptor.config.get("icons_base_path", "/data/static"),
        )
        #
        if zip_path.get("ok"):
            unzip_file(
                zip_path.get("path"),
                self.descriptor.config.get("icons_base_path", "/data/static"),
                self.descriptor.config.get("icons_zip_subfolder", None),
            )

    # pylint: disable=R,W0613
    @web.method()
    def migrate_toolkit_selected_tools(self, *args, **kwargs):
        """Admin task: migrate selected_tools in EliteATool.settings and EntityToolMapping.

        Supports adding, removing, and renaming tool entries across all or specific projects,
        with an optional dry-run mode.

        Param format:
            "<toolkit_type>;<operations>;project_id=<all|N>[;dry_run]"

        Operations (comma-separated):
            +tool_name          - add tool to selected_tools if missing
            tool_name           - remove tool from selected_tools
            old_name>new_name   - rename tool (remove old, append new)

        Examples:
            "inventory;+ask;project_id=all;dry_run"
                All projects, inventory toolkits: add ask where a persisted selection is missing it

            "github;index_data>indexData,search_index;project_id=all"
                All projects, github toolkits: rename index_data->indexData, remove search_index

            "artifact;read_file_chunk;project_id=all;dry_run"
                All projects, artifact toolkits: remove read_file_chunk (dry run only)

            "gitlab;list_repos;project_id=34"
                Project 34 only, gitlab toolkits: remove list_repos

            "github;old_tool>new_tool;project_id=34;dry_run"
                Project 34 only, github toolkits: rename old_tool->new_tool (dry run)

        Idempotent: safe to run multiple times with the same arguments.
        Always run with dry_run first to verify expected changes.
        """
        log.info("Starting migrate_toolkit_selected_tools")
        start_ts = time.time()
        #
        try:
            param = kwargs.get("param", "")
            log.info("Param: %s", repr(param))
            result = run_selected_tools_migration(param)
            log.info("Result: %s", result)
        except:  # pylint: disable=W0702
            log.exception("Got exception during migrate_toolkit_selected_tools")
        #
        end_ts = time.time()
        log.info("Exiting migrate_toolkit_selected_tools (duration = %s)", end_ts - start_ts)

    @web.method()
    def migrate_list_collections_to_list_indexes(self, *args, **kwargs):
        """Admin task: rename indexer tool 'list_collections' -> 'list_indexes' across all
        surfaces where a toolkit's selected tools are persisted.

        The ELITEA SDK renamed the indexer tool from `list_collections` to `list_indexes`.
        Persisted references in the DB must be updated on three surfaces:
            1. EliteATool.settings['selected_tools']
            2. EntityToolMapping.selected_tools
            3. ApplicationVersion.instructions (pipeline YAML text)

        This method:
            - Discovers per project which toolkit types still hold a 'list_collections'
              reference (data-driven — no hardcoded type list, so future indexer-derived
              toolkits are covered automatically).
            - Dispatches the existing rename engine `run_selected_tools_migration` for
              each discovered (project, toolkit_type) pair.
            - Runs an explicit safety-net pipeline sweep per project so pipeline-only
              projects (no matching toolkit) are still covered.

        Idempotent: word-boundary regex + per-op guards mean re-runs are no-ops.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"    - dry run across all projects (recommended first)
            "project_id=all"            - migrate all projects
            "project_id=34"             - migrate project 34 only
            "project_id=34;dry_run"     - dry run for project 34

        Always run with dry_run first to verify expected changes.
        """
        from sqlalchemy import cast, String  # pylint: disable=C0415
        from ..models.elitea_tools import EliteATool, EntityToolMapping  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error(
                            "migrate_list_collections_to_list_indexes: invalid project_id '%s'", value
                        )
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error(
                "migrate_list_collections_to_list_indexes: project_id= is required. "
                "Format: project_id=<all|N>[;dry_run]"
            )
            return {
                "migrated": 0,
                "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]",
            }

        prefix = "[DRY RUN] " if dry_run else ""
        log.info(
            "Starting migrate_list_collections_to_list_indexes (dry_run=%s, project_id_filter=%s)",
            dry_run, project_id_filter,
        )
        start_ts = time.time()

        rename_ops = [{"action": "rename", "old_name": "list_collections", "new_name": "list_indexes"}]

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_list_collections_to_list_indexes: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        totals = {
            "projects_scanned": 0,
            "types_discovered": set(),
            "toolkits_affected": 0,
            "entity_mappings_affected": 0,
            "tools_renamed": 0,
            "tool_mappings_renamed": 0,
            "pipeline_versions_scanned": 0,
            "pipeline_versions_affected": 0,
            "errors": 0,
        }
        per_project_details = []

        for project in projects:
            project_id = project['id']
            totals["projects_scanned"] += 1
            project_types = set()

            try:
                # Discover toolkit types still referencing 'list_collections'
                # in selected_tools (either on the toolkit or on any entity mapping).
                # ORM used so the per-project schema resolves via search_path.
                pat = "%list_collections%"
                with db.with_project_schema_session(project_id) as session:
                    types_from_tools = {
                        row[0] for row in session.query(EliteATool.type).filter(
                            cast(EliteATool.settings, String).like(pat)
                        ).distinct().all() if row[0]
                    }
                    types_from_mappings = {
                        row[0] for row in session.query(EliteATool.type)
                        .join(EntityToolMapping, EntityToolMapping.tool_id == EliteATool.id)
                        .filter(cast(EntityToolMapping.selected_tools, String).like(pat))
                        .distinct().all() if row[0]
                    }
                    project_types = types_from_tools | types_from_mappings

                if project_types:
                    log.info(
                        "%sproject %s: discovered %d toolkit type(s) with 'list_collections': %s",
                        prefix, project_id, len(project_types), sorted(project_types),
                    )

                totals["types_discovered"].update(project_types)

                # Per-type dispatch through the existing rename engine.
                per_type_summaries = []
                for tk_type in sorted(project_types):
                    param_str = f"{tk_type};list_collections>list_indexes;project_id={project_id}"
                    if dry_run:
                        param_str += ";dry_run"

                    try:
                        result = run_selected_tools_migration(param_str) or {}
                    except Exception:  # pylint: disable=W0703
                        log.exception(
                            "%smigrate_list_collections_to_list_indexes: engine error "
                            "for project %s, type %s", prefix, project_id, tk_type,
                        )
                        totals["errors"] += 1
                        continue

                    totals["toolkits_affected"] += result.get("toolkits_affected", 0)
                    totals["entity_mappings_affected"] += result.get("entity_mappings_affected", 0)
                    totals["tools_renamed"] += result.get("tools_renamed", 0)
                    totals["tool_mappings_renamed"] += result.get("tool_mappings_renamed", 0)
                    # Pipeline totals from the engine are captured by the safety-net
                    # pass below to avoid double-counting.
                    per_type_summaries.append({
                        "toolkit_type": tk_type,
                        "toolkits_affected": result.get("toolkits_affected", 0),
                        "entity_mappings_affected": result.get("entity_mappings_affected", 0),
                    })

                # Safety-net pipeline sweep: handles pipeline-only projects (no matching
                # toolkits) and is idempotent when the engine already ran.
                try:
                    pipeline_result = migrate_project_pipeline_instructions(
                        project_id, rename_ops, dry_run,
                    )
                    totals["pipeline_versions_scanned"] += pipeline_result.get(
                        "pipeline_versions_scanned", 0
                    )
                    totals["pipeline_versions_affected"] += pipeline_result.get(
                        "pipeline_versions_affected", 0
                    )
                except Exception:  # pylint: disable=W0703
                    log.exception(
                        "%smigrate_list_collections_to_list_indexes: pipeline sweep error "
                        "for project %s", prefix, project_id,
                    )
                    totals["errors"] += 1

                per_project_details.append({
                    "project_id": project_id,
                    "types_discovered": sorted(project_types),
                    "per_type": per_type_summaries,
                })
            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_list_collections_to_list_indexes: error in project %s",
                    prefix, project_id,
                )
                totals["errors"] += 1

        end_ts = time.time()
        summary = {
            "dry_run": dry_run,
            "projects_scanned": totals["projects_scanned"],
            "types_discovered": sorted(totals["types_discovered"]),
            "toolkits_affected": totals["toolkits_affected"],
            "entity_mappings_affected": totals["entity_mappings_affected"],
            "tools_renamed": totals["tools_renamed"],
            "tool_mappings_renamed": totals["tool_mappings_renamed"],
            "pipeline_versions_scanned": totals["pipeline_versions_scanned"],
            "pipeline_versions_affected": totals["pipeline_versions_affected"],
            "errors": totals["errors"],
            "duration_seconds": round(end_ts - start_ts, 2),
        }
        log.info(
            "%sExiting migrate_list_collections_to_list_indexes — %s (projects_scanned=%s, "
            "types_discovered=%s, toolkits_affected=%s, entity_mappings_affected=%s, "
            "pipeline_versions_affected=%s, errors=%s, duration=%ss)",
            prefix,
            "would migrate" if dry_run else "migrated",
            summary["projects_scanned"], summary["types_discovered"],
            summary["toolkits_affected"], summary["entity_mappings_affected"],
            summary["pipeline_versions_affected"], summary["errors"],
            summary["duration_seconds"],
        )
        return summary

    @web.method()
    def migrate_provider_hub_secrets(self, *args, **kwargs):
        """Admin task: move plain-text secrets in provider hub toolkit settings to Vault.

        Iterates all projects, finds provider-hub-type EliteATool records whose
        toolkit_configuration_* fields still hold plain-text secret values, wraps
        them as SecretString, and calls store_secrets() so the Vault reference
        replaces the plain text in the DB.

        Idempotent: safe to run multiple times — skips fields already stored as
        {{secret.xxx}} Vault references.

        Param format (optional):
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all"            - migrate all projects
            "project_id=all;dry_run"    - dry run across all projects (no DB writes)
            "project_id=34"             - migrate project 34 only
            "project_id=34;dry_run"     - dry run for project 34

        Always run with dry_run first to verify expected changes.
        """
        from tools import db, serialize, store_secrets  # pylint: disable=C0415
        from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415
        from ..models.all import EliteATool  # pylint: disable=C0415
        from ..utils.application_tools import wrap_provider_hub_secret_fields  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.warning("migrate_provider_hub_secrets: invalid project_id '%s', scanning all", value)
            elif seg_lower == "dry_run":
                dry_run = True

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("Starting migrate_provider_hub_secrets (dry_run=%s, project_id_filter=%s)", dry_run, project_id_filter)
        start_ts = time.time()
        total_migrated = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_provider_hub_secrets: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']
            log.info("%smigrate_provider_hub_secrets: scanning project %s", prefix, project_id)

            try:
                with db.with_project_schema_session(project_id) as session:
                    toolkits = session.query(EliteATool).all()

                    for toolkit in toolkits:
                        settings = dict(toolkit.settings or {})

                        # wrap_provider_hub_secret_fields mutates settings in-place;
                        # it returns without changes if no secret fields are found.
                        settings_before = dict(settings)
                        wrap_provider_hub_secret_fields(toolkit.type, settings, project_id)
                        needs_update = settings != settings_before

                        if needs_update:
                            log.info(
                                "%smigrate_provider_hub_secrets: %stoolkit "
                                "id=%s type=%s in project %s",
                                prefix, "would migrate " if dry_run else "migrated ",
                                toolkit.id, toolkit.type, project_id
                            )
                            if not dry_run:
                                store_secrets(settings, project_id)
                                toolkit.settings = serialize(settings)
                                flag_modified(toolkit, 'settings')
                            total_migrated += 1

                    if not dry_run:
                        session.commit()

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_provider_hub_secrets: error in project %s", prefix, project_id
                )

        end_ts = time.time()
        log.info(
            "%sExiting migrate_provider_hub_secrets — %s %s toolkit(s) (duration = %s)",
            prefix, "would migrate" if dry_run else "migrated", total_migrated, end_ts - start_ts
        )
        return {"migrated": total_migrated, "dry_run": dry_run}

    @web.method()
    def migrate_application_description_size(self, *args, **kwargs):
        """Admin task: increase description column size in applications table from VARCHAR(1024) to VARCHAR(2304).

        Iterates all projects and runs ALTER TABLE on each project schema.
        Idempotent: safe to run multiple times — PostgreSQL no-ops if the column is already wider.

        Param format (optional):
            "project_id=<all|N>"

        Examples:
            "project_id=all"  - migrate all projects
            "project_id=34"   - migrate project 34 only
        """
        from sqlalchemy import text  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        project_id_filter = None

        for seg in [s.strip() for s in param.split(";")]:
            if seg.lower().startswith("project_id="):
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.warning("migrate_application_description_size: invalid project_id '%s', scanning all", value)

        log.info("Starting migrate_application_description_size (project_id_filter=%s)", project_id_filter)
        start_ts = time.time()
        total_migrated = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_application_description_size: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']
            log.info("migrate_application_description_size: processing project %s", project_id)

            try:
                with db.with_project_schema_session(project_id) as session:
                    session.execute(
                        text(f"ALTER TABLE p_{project_id}.applications ALTER COLUMN description TYPE VARCHAR(2304)")
                    )
                    session.commit()
                total_migrated += 1
            except Exception:  # pylint: disable=W0703
                log.exception("migrate_application_description_size: error in project %s", project_id)

        end_ts = time.time()
        log.info(
            "Exiting migrate_application_description_size — migrated %s project(s) (duration = %s)",
            total_migrated, end_ts - start_ts
        )
        return {"migrated": total_migrated}

    @web.method()
    def migrate_skill_publish_columns(self, *args, **kwargs):
        """Admin task: add the skill-publishing columns to each project schema.

        Adds ``shared_owner_id``/``shared_id`` to ``skills`` and ``status`` to
        ``skill_versions`` (plus a status index) on every project schema.
        Idempotent (``ADD COLUMN IF NOT EXISTS``): safe to run multiple times.

        Param format (optional):
            "project_id=<all|N>"
        """
        from ..utils.skill_publish_schema import apply_skill_publish_columns

        param = kwargs.get("param", "") or ""
        project_id_filter = None
        for seg in [s.strip() for s in param.split(";")]:
            if seg.lower().startswith("project_id="):
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.warning(
                            "migrate_skill_publish_columns: invalid project_id '%s', scanning all", value)

        try:
            if project_id_filter is not None:
                project_ids = [project_id_filter]
            else:
                project_ids = [
                    p["id"] for p in (
                        self.context.rpc_manager.call.project_list(filter_={"create_success": True}) or []
                    )
                ]
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_skill_publish_columns: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        migrated, failed = apply_skill_publish_columns(project_ids)
        return {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed}

    @web.method()
    def migrate_skill_run_settings_column(self, *args, **kwargs):
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, kwargs.get("param"))
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_skill_run_settings_column: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        migrated, failed = apply_skill_run_settings_column(project_ids)
        return {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed}

    @web.method()
    def ensure_webhook_trigger_columns(self, *args, **kwargs):
        """Admin task: add the webhook-trigger columns to entity_schedules (R-2.0.9, #7398). Idempotent.

        Param: "project_id=<all|N>[;dry_run]"; a dry run lists the projects still missing them.
        """
        from ..utils.webhook_trigger_schema import (  # pylint: disable=C0415
            apply_webhook_trigger_columns, project_ids_pending,
        )
        task = "ensure_webhook_trigger_columns"
        values, error = _parse_project_param(task, kwargs.get("param", "") or "", "project_id=<all|N>[;dry_run]")
        if error:
            return {"migrated": 0, "error": error}
        try:
            pending = set(project_ids_pending())
            if values["project_id"] == "all":
                project_ids = [p["id"] for p in (
                    self.context.rpc_manager.call.project_list(filter_={"create_success": True}) or []
                )]
            else:
                project_ids = [values["project_id"]]
        except Exception:  # pylint: disable=W0703
            log.exception("%s: failed to list projects", task)
            return {"migrated": 0, "error": "failed to list projects"}
        targets = sorted(pid for pid in project_ids if pid in pending)
        migrated, failed = apply_webhook_trigger_columns(targets, dry_run=values["dry_run"])
        log.info("%s%s: migrated=%s failed=%s", "[DRY RUN] " if values["dry_run"] else "", task, migrated, failed)
        return {"migrated": len(migrated), "projects": migrated, "failed": len(failed),
                "failed_projects": failed, "dry_run": values["dry_run"]}

    @web.method()
    def ensure_toolkit_index_schedule_columns(self, *args, **kwargs):
        """Admin task: let entity_schedules hold toolkit index schedules (R-2.0.9). Idempotent.

        Makes application_id nullable, adds toolkit_id and index_name, widens the entity_type check and adds the
        target check and the one-schedule-per-index unique index. Run it before the release code reads schedules.

        Param: "project_id=<all|N>[;dry_run]"; a dry run lists the projects still missing the shape.
        """
        from ..utils.toolkit_index_schedule_ddl import (  # pylint: disable=C0415
            apply_toolkit_index_schedule_columns, toolkit_index_pending_project_ids,
        )
        task = "ensure_toolkit_index_schedule_columns"
        values, error = _parse_project_param(task, kwargs.get("param", "") or "", "project_id=<all|N>[;dry_run]")
        if error:
            return {"migrated": 0, "error": error}
        try:
            pending = set(toolkit_index_pending_project_ids())
            project_ids = _target_project_ids(self.context.rpc_manager, f"project_id={values['project_id']}")
        except Exception:  # pylint: disable=W0703
            log.exception("%s: failed to list projects", task)
            return {"migrated": 0, "error": "failed to list projects"}
        targets = sorted(pid for pid in project_ids if pid in pending)
        migrated, failed = apply_toolkit_index_schedule_columns(targets, dry_run=values["dry_run"])
        log.info("%s%s: migrated=%s failed=%s", "[DRY RUN] " if values["dry_run"] else "", task, migrated, failed)
        return {"migrated": len(migrated), "projects": migrated, "failed": len(failed),
                "failed_projects": failed, "dry_run": values["dry_run"]}

    @web.method()
    def migrate_schedule_test_runs(self, *args, **kwargs):
        """Admin task: add the Test Run columns and indexes to entity_schedule_runs in each project schema (R-2.0.8).

        Adds ``form`` and ``application_id``, lets ``schedule_id`` be NULL, and creates the Test Run indexes. Idempotent;
        new projects get them from ``create_all``. A project is one transaction.

        Param format (optional):
            "project_id=<all|N>[;dry_run=false]"

        Examples:
            "project_id=all"              - dry run across all projects (default; changes nothing)
            "project_id=34;dry_run=false" - migrate project 34
        """
        from ..utils.schedule_test_run_schema import (  # pylint: disable=C0415
            dry_run_flag, run_schedule_test_run_migration,
        )

        param = kwargs.get("param")
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_schedule_test_runs: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        return run_schedule_test_run_migration(project_ids, dry_run_flag(param))

    @web.method()
    def clear_paused_schedule_next_run(self, *args, **kwargs):
        """Admin task: clear next_run of the schedules that were paused before a pause cleared it. Idempotent.

        Schedules paused now have no next run; the list and the details read the column as it is, so a stale value
        of an older pause shows and sorts wrong until this runs. A project is one transaction.

        Param format (optional):
            "project_id=<all|N>[;dry_run=false]"

        Examples:
            "project_id=all"              - dry run across all projects (default; changes nothing)
            "project_id=34;dry_run=false" - clear project 34
        """
        from ..utils.schedule_lifecycle import CLEAR_PAUSED_NEXT_RUN  # pylint: disable=C0415
        from ..utils.schedule_test_run_schema import dry_run_flag  # pylint: disable=C0415
        from ..utils.skill_publish_schema import apply_project_statements  # pylint: disable=C0415

        param = kwargs.get("param")
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("clear_paused_schedule_next_run: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        if dry_run_flag(param):
            return {"migrated": len(project_ids), "failed": 0, "failed_projects": [], "dry_run": True}
        migrated, failed = apply_project_statements(project_ids, (CLEAR_PAUSED_NEXT_RUN,))
        return {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed, "dry_run": False}

    @web.method()
    def index_message_groups_by_conversation(self, *args, **kwargs):
        """Admin task: index chat_message_group by (conversation_id, id) for the Run History status. Idempotent.

        The run outcome reads each conversation's last message group; without this index the Status filter is slow
        on a project with many chats (PR elitea_core#766 review). Built with CREATE INDEX CONCURRENTLY, so writes to
        the table are not locked. A project that has the index is left alone; a failing project is listed and the
        run goes on.

        Param format (optional):
            "project_id=<all|N>[;dry_run=false]"

        Examples:
            "project_id=all"              - dry run across all projects (default; changes nothing)
            "project_id=34;dry_run=false" - build the index in project 34
            "project_id=all;dry_run=false" - build it in every project
        """
        from ..utils.admin_task_params import dry_run_flag  # pylint: disable=C0415
        from ..utils.message_group_index import run_message_group_index  # pylint: disable=C0415

        param = kwargs.get("param")
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("index_message_groups_by_conversation: failed to list projects")
            return {"error": "failed to list projects"}

        return run_message_group_index(project_ids, dry_run_flag(param))

    @web.method()
    def migrate_elitea_builder_keys(self, *args, **kwargs):
        """Admin task: merge the three builder modules into Elitea Builder (R-2.0.9, #7383). Idempotent.

        Rewrites internal_mcp, skill_builder and project_context_builder to elitea_builder in the meta of every
        agent version and conversation (other keys and their order are kept), and fills the Elitea Builder module
        defaults (OR of the old Chats / Agents defaults, legacy personalization as fallback). A project is one
        transaction; a failing project is listed and the run goes on.

        Param format (optional):
            "project_id=<all|N>[;dry_run=false]"

        Examples:
            "project_id=all"                - dry run across all projects (default; changes nothing)
            "project_id=all;dry_run=false"  - migrate everywhere
        """
        from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415
        from ..models.all import ApplicationVersion  # pylint: disable=C0415
        from ..models.conversation import Conversation  # pylint: disable=C0415
        from ..utils.admin_task_params import dry_run_flag  # pylint: disable=C0415
        from ..utils.builder_keys import migrate_rows, run_builder_keys_migration  # pylint: disable=C0415

        param = kwargs.get("param")
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_elitea_builder_keys: failed to list projects")
            return {"error": "failed to list projects"}

        def migrate_project(pid, dry_run):
            with db.get_session(pid) as session:
                versions = migrate_rows(session.query(ApplicationVersion).all(), dry_run, flag_modified)
                conversations = migrate_rows(session.query(Conversation).all(), dry_run, flag_modified)
                if not dry_run:
                    session.commit()
            return versions, conversations

        def migrate_settings(pid, dry_run):
            return self.context.rpc_manager.timeout(30).social_migrate_builder_module_settings(pid, dry_run)

        result = run_builder_keys_migration(project_ids, migrate_project, migrate_settings, dry_run_flag(param))
        for pid in result["failed_projects"]:
            log.error("migrate_elitea_builder_keys: project %s failed", pid)
        log.info("migrate_elitea_builder_keys: %s", result)
        return result

    @web.method()
    def enable_builder_default_modules(self, *args, **kwargs):
        """Admin task: Elitea Builder on, Ask User on for Chats and off for Agents, as default modules for every user
        (R-2.0.9, #7383). Idempotent.

        Turns the Elitea Builder Chats and Agents defaults on, the Chats Ask User default on and the Agents one off (an
        agent with Ask User can't be scheduled or triggered by a webhook) in every stored per-project module settings
        row, whatever the user had set, and in the legacy personalization where it holds them.
        Existing agents and chats are not changed: the defaults apply to new ones. Run after
        migrate_elitea_builder_keys.

        Param format (optional):
            "project_id=<all|N>[;dry_run=true]"

        Examples:
            "project_id=all"                - enable everywhere (default)
            "project_id=all;dry_run=true"   - dry run: report counts, change nothing
        """
        from ..utils.admin_task_params import dry_run_flag  # pylint: disable=C0415
        from ..utils.builder_keys import run_enable_default_modules  # pylint: disable=C0415

        param = kwargs.get("param")
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("enable_builder_default_modules: failed to list projects")
            return {"error": "failed to list projects"}

        rpc = self.context.rpc_manager.timeout(30)
        result = run_enable_default_modules(
            project_ids,
            lambda pid, dry_run: rpc.social_enable_builder_default_modules(pid, dry_run),
            lambda dry_run: rpc.social_enable_legacy_builder_default_modules(dry_run),
            dry_run_flag(param, default=False),
        )
        for pid in result["failed_projects"]:
            log.error("enable_builder_default_modules: project %s failed", pid)
        if result["legacy_failed"]:
            log.error("enable_builder_default_modules: the legacy personalization was not updated")
        log.info("enable_builder_default_modules: %s", result)
        return result

    @web.method()
    def close_stuck_chat_runs(self, *args, **kwargs):
        """Admin task: end chat answers stuck "streaming" that nothing will end any more (R-2.0.9, EL-7385).

        A send that broke before dispatch leaves a response row with is_streaming and no task id; a task that died
        without a stream end (indexer crash, restart) leaves it with its task id. The chat list already ignores
        both once they are old; this ends them in the database. Only rows older than ``older_than_hours``
        (default 24, past the longest run allowed) are touched, with a task id or without, so a live run is
        never ended.

        Param format (optional):
            "project_id=<all|N>[;older_than_hours=24][;dry_run=false]"

        Examples:
            "project_id=all"                                - dry run across all projects (default; changes nothing)
            "project_id=all;dry_run=false"                  - end them everywhere
            "project_id=34;older_than_hours=48;dry_run=false" - project 34, rows older than two days
        """
        from ..utils.admin_task_params import dry_run_flag  # pylint: disable=C0415
        from ..utils.running_conversations import cleanup_hours, run_stuck_cleanup  # pylint: disable=C0415

        param = kwargs.get("param")
        hours = cleanup_hours(param)
        if hours is None:
            log.error("close_stuck_chat_runs: older_than_hours must be a positive integer")
            return {"closed": 0, "error": "older_than_hours must be a positive integer"}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("close_stuck_chat_runs: failed to list projects")
            return {"closed": 0, "error": "failed to list projects"}

        result = run_stuck_cleanup(db.get_session, project_ids, hours, dry_run_flag(param))
        for failed in result["failed_projects"]:
            log.error("close_stuck_chat_runs: project %s failed", failed["project_id"])
        log.info("close_stuck_chat_runs: %s", result)
        return result

    @web.method()
    def sweep_api_runs(self, *args, **kwargs):
        """Admin task: delete REST and MCP runs older than the retention now (R-2.0.9, #7812). Dry run by default.

        The nightly schedule ``api_run_retention`` runs the same sweep. Only agent and pipeline runs whose
        ``execution_type`` is api or mcp are deleted; a live run, a run with a working share link and a run an
        unfinished history evaluation reads are kept. The age defaults to Admin -> Features -> Run History.

        Param format (optional):
            "project_id=<all|N>[;older_than_days=N][;dry_run=false]"

        Examples:
            "project_id=all"                                - count what would be deleted (default; changes nothing)
            "project_id=all;dry_run=false"                  - delete everywhere, at the configured age
            "project_id=34;older_than_days=7;dry_run=false" - project 34, runs older than a week
        """
        from ..rpc.api_run_retention import run_sweep  # pylint: disable=C0415
        from ..utils.admin_task_params import dry_run_flag  # pylint: disable=C0415
        from ..utils.api_run_retention import older_than_days_param, retention_days  # pylint: disable=C0415

        param = kwargs.get("param")
        try:
            days = older_than_days_param(param) or retention_days(self.descriptor.config)
        except ValueError:
            log.error("sweep_api_runs: older_than_days must be a positive integer")
            return {"error": "older_than_days must be a positive integer"}
        if days <= 0:
            log.info("sweep_api_runs: retention is off; pass older_than_days to sweep anyway")
            return {"skipped": "retention is off", "retention_days": 0}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("sweep_api_runs: failed to list projects")
            return {"error": "failed to list projects"}

        dry_run = dry_run_flag(param)
        if dry_run:  # a count only; quick, so the result comes back with the task
            result = run_sweep(self, project_ids, days, dry_run=True)
            log.info("sweep_api_runs: %s", result)
            return result

        # A real sweep can take up to its 20 minute budget: run it off the task, under the same lock as the nightly
        # one, so a retried start finds the lock and is refused instead of running a second sweep
        from threading import Thread  # pylint: disable=C0415

        def _run():
            try:
                result = run_sweep(self, project_ids, days)
                for failed in result.get("failed_projects", []):
                    log.error("sweep_api_runs: project %s failed", failed["project_id"])
                log.info("sweep_api_runs: %s", result)
            except Exception:  # pylint: disable=W0703
                log.exception("sweep_api_runs: sweep failed")

        Thread(target=_run, name="api-run-retention-task", daemon=True).start()
        log.info("sweep_api_runs: started for %s project(s), older than %s days", len(project_ids), days)
        return {"started": True, "retention_days": days, "projects": len(project_ids)}

    @web.method()
    def index_api_run_retention(self, *args, **kwargs):
        """Admin task: index the REST and MCP runs by age for the retention sweep (R-2.0.9, #7812). Idempotent.

        A partial index on chat_conversations (created_at) over api and mcp rows only, built CONCURRENTLY so writes
        are not locked. The sweep builds it itself in each project before its first delete; this task builds it ahead
        of time, or reports where it is missing.

        Param format (optional):
            "project_id=<all|N>[;dry_run=false]"

        Examples:
            "project_id=all"               - dry run across all projects (default; changes nothing)
            "project_id=all;dry_run=false" - build it in every project
        """
        from ..utils.admin_task_params import dry_run_flag  # pylint: disable=C0415
        from ..utils.api_run_retention import RETENTION_INDEX_CREATE, RETENTION_INDEX_NAME  # pylint: disable=C0415
        from ..utils.message_group_index import ConcurrentIndex, run_concurrent_index  # pylint: disable=C0415

        param = kwargs.get("param")
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("index_api_run_retention: failed to list projects")
            return {"error": "failed to list projects"}

        index = ConcurrentIndex(RETENTION_INDEX_NAME, RETENTION_INDEX_CREATE, "api run retention index")
        return run_concurrent_index(index, project_ids, dry_run_flag(param))

    @web.method()
    def create_agent_identity_tables(self, *args, **kwargs):
        """Admin task: create the agent identity tables in each project schema (R-2.0.8, #6756, C-1009).

        Creates ``agent_identity_binding`` and ``execution_security_context`` where they are missing, and drops the
        NOT NULL of ``execution_security_context.agent_binding_ref`` where it is still there (a development run has no
        binding, #7213; ``relaxed`` in the result). New projects get them from ``create_all`` and a startup guard
        covers the rest, so this is the operator's way to report (dry run) and re-run. Idempotent; schemas that have
        both tables and the relaxed column are left alone.

        Param format (required):
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - report which projects lack the tables (``migrated`` = would create)
            "project_id=all"          - create them everywhere they are missing
            "project_id=3"            - project 3 only
        """
        from ..utils.agent_identity_schema import (  # pylint: disable=C0415
            apply_identity_tables, apply_nullable_binding_ref, project_ids_missing_identity_tables,
            project_ids_with_not_null_binding_ref,
        )

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("create_agent_identity_tables: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error("create_agent_identity_tables: project_id= is required. Format: project_id=<all|N>[;dry_run]")
            return {"migrated": 0, "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]"}

        try:
            if project_id_filter is not None:
                project_ids = [project_id_filter]
            else:
                project_ids = [
                    p["id"] for p in (
                        self.context.rpc_manager.call.project_list(filter_={"create_success": True}) or []
                    )
                ]
            missing = set(project_ids_missing_identity_tables())
            strict = set(project_ids_with_not_null_binding_ref())
        except Exception:  # pylint: disable=W0703
            log.exception("create_agent_identity_tables: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        migrated, failed = apply_identity_tables([pid for pid in project_ids if pid in missing], dry_run=dry_run)
        relaxed, not_relaxed = apply_nullable_binding_ref([pid for pid in project_ids if pid in strict], dry_run=dry_run)
        log.info(
            "%screate_agent_identity_tables: migrated=%s failed=%s relaxed=%s",
            "[DRY RUN] " if dry_run else "", len(migrated), len(failed), len(relaxed),
        )
        return {"migrated": len(migrated), "failed": len(failed) + len(not_relaxed),
                "failed_projects": failed + not_relaxed, "relaxed": len(relaxed), "dry_run": dry_run}

    @web.method()
    def manage_agent_identity_binding(self, *args, **kwargs):
        """Admin task: create a binding for one agent version and move it through its lifecycle (R-2.0.8, #6756, C-1009).

        Works with credential governance off, so bindings can be prepared before it is switched on.
        Every change is audited in the same transaction. Suspend and retire revoke the binding's live runs.

        Param format (required):
            "project_id=N;application_id=A;version_id=V;mode=<m>;action=<a>[;approval_ref=...][;policy_revision=...][;dry_run]"

        Modes: dedicated_agent, runtime_domain_binding, elitea_native.
        Actions: create (draft, digest of the current definition), submit (draft -> pending_approval),
        activate (needs approval_ref and policy_revision, and another operator than the one who created or
        submitted the binding), suspend, resume, retire, rebind (active or suspended -> pending_approval for the
        definition as it is now: digest recomputed, approval cleared, live runs revoked).

        Examples:
            "project_id=3;application_id=7;version_id=21;mode=elitea_native;action=create"
            "project_id=3;application_id=7;version_id=21;mode=elitea_native;action=activate;approval_ref=CHG-12;policy_revision=2026-10-1"
        """
        from ..utils.binding_admin import manage_binding  # pylint: disable=C0415

        result = manage_binding(self, kwargs.get("param", "") or "", kwargs.get("_executing_user_id") or 0)
        log.info("manage_agent_identity_binding: %s", {k: v for k, v in result.items() if k != "definition_digest"})
        return result

    @web.method()
    def create_mandate_tables(self, *args, **kwargs):
        """Admin task: create the autonomous mandate table in each project schema (R-2.0.8, #6947, C-1009).

        Creates ``autonomous_mandate`` where it is missing. New projects get it from ``create_all`` and a startup
        guard covers the rest, so this is the operator's way to report (dry run) and re-run. Idempotent.

        Param format (required):
            "project_id=<all|N>[;dry_run]"
        """
        from ..utils.agent_identity_schema import (  # pylint: disable=C0415
            apply_mandate_tables, project_ids_missing_mandate_tables,
        )

        param = kwargs.get("param", "") or ""
        values, error = _parse_project_param("create_mandate_tables", param, "project_id=<all|N>[;dry_run]")
        if error:
            return {"migrated": 0, "error": error}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
            missing = set(project_ids_missing_mandate_tables())
        except Exception:  # pylint: disable=W0703
            log.exception("create_mandate_tables: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        migrated, failed = apply_mandate_tables(
            [pid for pid in project_ids if pid in missing], dry_run=values["dry_run"])
        log.info(
            "%screate_mandate_tables: migrated=%s failed=%s",
            "[DRY RUN] " if values["dry_run"] else "", len(migrated), len(failed),
        )
        return {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed,
                "dry_run": values["dry_run"]}

    @web.method()
    def create_skill_file_tables(self, *args, **kwargs):
        """Admin task: create the skill file manifest table in each project schema (R-2.0.9, #7185).

        Creates ``skill_version_files`` where it is missing. New projects get it from ``create_all`` and a startup
        guard covers the rest, so this is the operator's way to report (dry run) and re-run. Idempotent.

        Param format (required):
            "project_id=<all|N>[;dry_run]"
        """
        param = kwargs.get("param", "") or ""
        values, error = _parse_project_param("create_skill_file_tables", param, "project_id=<all|N>[;dry_run]")
        if error:
            return {"migrated": 0, "error": error}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
            missing = set(project_ids_missing_tables(SKILL_FILE_TABLES))
        except Exception:  # pylint: disable=W0703
            log.exception("create_skill_file_tables: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        migrated, failed = apply_tables(
            [pid for pid in project_ids if pid in missing], SKILL_FILE_TABLES, dry_run=values["dry_run"])
        log.info(
            "%screate_skill_file_tables: migrated=%s failed=%s",
            "[DRY RUN] " if values["dry_run"] else "", len(migrated), len(failed),
        )
        return {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed,
                "dry_run": values["dry_run"]}

    @web.method()
    def sweep_skill_files(self, *args, **kwargs):
        """Admin task: delete skill file objects that no manifest row references (R-2.0.9, #7185).

        Lists each project's ``skill-files`` bucket and removes the keys its ``skill_version_files`` rows do not
        name, keeping objects younger than an hour (an upload whose row is not committed yet). Version and skill
        deletes already release their own objects; this reclaims what a failed write or a cross-project delete left.

        Param format (required):
            "project_id=<all|N>[;dry_run]"
        """
        param = kwargs.get("param", "") or ""
        values, error = _parse_project_param("sweep_skill_files", param, "project_id=<all|N>[;dry_run]")
        if error:
            return {"deleted": 0, "error": error}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("sweep_skill_files: failed to list projects")
            return {"deleted": 0, "error": "failed to list projects"}

        swept, failed = [], []
        for project_id in project_ids:
            try:
                swept.append(sweep_project_skill_files(project_id, dry_run=values["dry_run"]))
            except Exception:  # pylint: disable=W0703
                log.exception("sweep_skill_files: failed for project %s", project_id)
                failed.append({"project_id": project_id})
        deleted = sum(len(result["deleted"]) for result in swept)
        kept_undated = sum(result.get("kept_undated", 0) for result in swept)
        log.info(
            "%ssweep_skill_files: deleted=%s kept_undated=%s failed=%s",
            "[DRY RUN] " if values["dry_run"] else "", deleted, kept_undated, len(failed),
        )
        return {"deleted": deleted, "kept_undated": kept_undated,
                "projects": [result for result in swept if result["deleted"] or result.get("kept_undated")],
                "failed": len(failed), "failed_projects": failed, "dry_run": values["dry_run"]}

    @web.method()
    def create_governance_settings_tables(self, *args, **kwargs):
        """Admin task: create the tables of the credential governance switch in the public schema (R-2.0.8, #7120, C-1009).

        Creates ``credential_governance_settings`` and ``credential_governance_settings_history`` where they are
        missing, and adds to an existing table the columns that came after it (``allow_development_runs``, #7213).
        They are not created at startup, so until this runs the switch reads as "no stored row" (governance off) and
        the Admin UI cannot save; a table without the column reads with the flag's default and cannot be saved either.
        Idempotent.

        Param format (optional):
            "dry_run"  - report which tables would be created (``would_create``) and create nothing
        """
        from ..utils.governance_settings import create_tables  # pylint: disable=C0415

        param = (kwargs.get("param", "") or "").strip()
        if param and param.lower() != "dry_run":
            log.error("create_governance_settings_tables: unknown param '%s'. Format: [dry_run]", param)
            return {"created": [], "error": "unknown param. Format: [dry_run]"}
        dry_run = bool(param)
        try:
            result = create_tables(dry_run=dry_run)
        except Exception as exc:  # pylint: disable=W0703
            log.error("create_governance_settings_tables: failed (%s)", type(exc).__name__)
            return {"created": [], "error": "failed; nothing was changed"}
        log.info("%screate_governance_settings_tables: %s", "[DRY RUN] " if dry_run else "", result)
        return result

    @web.method()
    def manage_autonomous_mandate(self, *args, **kwargs):
        """Admin task: create an autonomous mandate for one agent version and move it through its lifecycle
        (R-2.0.8, #6947, C-1009).

        Works with credential governance off, so mandates can be prepared before it is switched on. A mandate
        is created as a draft against the version's active identity binding, and is approved by someone who is
        neither its creator nor its owner. Every change is audited in the same transaction; leaving ``active``
        revokes the mandate's live runs.

        Param format (required):
            "project_id=N;action=<a>;..." with, for create,
            "version_id=V;owner_user_id=U;operations=run:schedule[,run:webhook];max_runtime_s=S;valid_until=<ISO-8601 with offset>",
            for approve "mandate=M;approval_ref=...;policy_revision=...", for the others "mandate=M"; "[;dry_run]".

        Actions: create, submit (draft -> pending_approval), reject (pending_approval -> draft), approve,
        suspend, resume, revoke. Validity is at most 180 days; max_runtime_s is 60..86400.

        Examples:
            "project_id=3;action=create;version_id=21;owner_user_id=5;operations=run:schedule;max_runtime_s=600;valid_until=2026-12-01T00:00:00+00:00"
            "project_id=3;action=approve;mandate=<uuid>;approval_ref=CHG-12;policy_revision=2026-10-1"
        """
        from ..utils.mandate_admin import manage_mandate  # pylint: disable=C0415

        result = manage_mandate(self, kwargs.get("param", "") or "", kwargs.get("_executing_user_id") or 0)
        log.info("manage_autonomous_mandate: %s", result)
        return result

    @web.method()
    def report_trigger_principals(self, *args, **kwargs):
        """Admin task: report the schedules and webhooks that run on the system user and what governance would
        do with each (R-2.0.8, #6947, C-1009). Read-only; works with governance off.

        Param format (required):
            "project_id=<all|N>[;principal=<legacy_system|delegation|mandate>]"

        Each row has the trigger kind, ids, enabled, the principal, the mandate and its state, and the governed
        outcome (ADMISSIBLE, MANDATE_REQUIRED, MANDATE_INACTIVE, MANDATE_EXPIRED, DENIED_OPERATION,
        AUTHORIZATION_REQUIRED, MANDATE_TABLE_MISSING). Projects that cannot be read are listed in failed_projects. No cron, secret, credential title or schedule body is ever returned.
        """
        from ..utils.trigger_report import PRINCIPALS, build_trigger_report  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        values, error = _parse_project_param(
            "report_trigger_principals", param, "project_id=<all|N>[;principal=<legacy_system|delegation|mandate>]",
            ("principal",))
        if error:
            return {"error": error}
        principal = values.get("principal")
        if principal is not None and principal not in PRINCIPALS:
            return {"error": f"invalid principal: '{principal}'"}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("report_trigger_principals: failed to list projects")
            return {"error": "failed to list projects"}

        rows, failed = build_trigger_report(project_ids, principal)
        outcomes = {}
        for row in rows:
            outcomes[row["governed_outcome"]] = outcomes.get(row["governed_outcome"], 0) + 1
        log.info("report_trigger_principals: rows=%s failed=%s outcomes=%s", len(rows), len(failed), outcomes)
        return {"count": len(rows), "outcomes": outcomes, "failed": len(failed), "failed_projects": failed,
                "rows": rows}

    @web.method()
    def migrate_eval_dataset_columns(self, *args, **kwargs):
        """Admin task: add the dataset-scoping columns to each project schema.

        Adds ``agent_id`` (owning agent, nullable) and ``is_shared`` (opt-in
        sharing flag) to ``eval_dataset``, and ``expected_trajectory`` (JSONB,
        nullable, #6809) and ``time_limit_seconds`` (integer, nullable, performance P-5) to
        ``eval_dataset_case``, on every project schema. Idempotent
        (``ADD COLUMN IF NOT EXISTS``): safe to run multiple times.

        Before adding the ``agent_id`` FK it deletes datasets whose agent no longer exists (left
        behind on schemas that had the column but not the FK), as the FK's ``ON DELETE CASCADE``
        would have. ``dry_run`` lists them per project and changes nothing.

        Param format (optional):
            "project_id=<all|N>[;dry_run]"
        """
        from ..utils.eval_dataset_schema import apply_eval_dataset_columns

        param = kwargs.get("param", "") or "project_id=all"
        values, error = _parse_project_param(
            "migrate_eval_dataset_columns", param, "project_id=<all|N>[;dry_run]")
        if error:
            return {"migrated": 0, "error": error}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_eval_dataset_columns: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        dry_run = values["dry_run"]
        migrated, failed, orphans = apply_eval_dataset_columns(project_ids, dry_run=dry_run)
        return {"dry_run": dry_run, "migrated": 0 if dry_run else len(migrated), "failed": len(failed),
                "failed_projects": failed, "orphaned_datasets": orphans}

    @web.method()
    def migrate_eval_case_usage_columns(self, *args, **kwargs):
        """Admin task: widen ``eval_case_usage.cost`` to NUMERIC(18,9) on each project schema.

        The column was first created as NUMERIC(18,8), which drops the last digit of the
        nano-USD ledger figure it is settled from (#6716). Skip on fresh environments:
        ``create_all`` already provisions NUMERIC(18,9). Idempotent (only alters a column whose
        scale is not 9; projects without the table are skipped): safe to run multiple times.

        Param format (optional):
            "project_id=<all|N>"
        """
        from ..utils.eval_case_usage_schema import apply_eval_case_usage_columns

        param = kwargs.get("param", "") or "project_id=all"
        _, error = _parse_project_param("migrate_eval_case_usage_columns", param, "project_id=<all|N>")
        if error:
            return {"migrated": 0, "error": error}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_eval_case_usage_columns: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        migrated, failed = apply_eval_case_usage_columns(project_ids)
        return {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed}

    @web.method()
    def migrate_eval_suite_columns(self, *args, **kwargs):
        """Admin task: add the ``description`` column to ``eval_suite`` on each
        project schema. Idempotent (``ADD COLUMN IF NOT EXISTS``): safe to run
        multiple times.

        Skip on fresh environments: ``create_all`` already provisions this column
        from the ORM model, so a brand-new deployment has nothing to migrate. Only
        run this on environments that already had ``eval_suite`` tables before this
        column was added (i.e. upgrading an existing deployment).

        Param format (optional):
            "project_id=<all|N>"
        """
        from ..utils.eval_suite_schema import apply_eval_suite_columns

        param = kwargs.get("param", "") or "project_id=all"
        _, error = _parse_project_param("migrate_eval_suite_columns", param, "project_id=<all|N>")
        if error:
            return {"migrated": 0, "error": error}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_eval_suite_columns: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        migrated, failed = apply_eval_suite_columns(project_ids)
        return {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed}

    @web.method()
    def migrate_eval_dimension_columns(self, *args, **kwargs):
        """Admin task: add the dimension agent-scoping + Code-engine columns to each
        project schema.

        Adds ``agent_id`` (owning agent, nullable), and ``code`` / ``return_contract``
        (EL-2444: Code-engine fold — the script/verdict-contract fields formerly on the
        now-deleted ``eval_code_validation`` table) to ``eval_dimension`` on every
        project schema. Idempotent (``ADD COLUMN IF NOT EXISTS``): safe to run
        multiple times.

        Param format (optional):
            "project_id=<all|N>"
        """
        from ..utils.eval_dimension_schema import apply_eval_dimension_columns

        param = kwargs.get("param", "") or "project_id=all"
        _, error = _parse_project_param("migrate_eval_dimension_columns", param, "project_id=<all|N>")
        if error:
            return {"migrated": 0, "error": error}
        try:
            project_ids = _target_project_ids(self.context.rpc_manager, param)
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_eval_dimension_columns: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        migrated, failed = apply_eval_dimension_columns(project_ids)
        return {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed}

    @web.method()
    def migrate_eval_binding_constraints(self, *args, **kwargs):
        """Admin task: add the eval_binding uniqueness constraints to each project schema.

        ``EvalBinding`` declares three ``UniqueConstraint``s, but eval tables are created by
        ``create_all``, which never alters an existing table — so any schema provisioned before those
        constraints existed has no DB-level guard against binding the same library item twice into
        one suite, and a duplicate silently doubles that criterion's weight in the headline.

        Idempotent (each ``ADD CONSTRAINT`` is guarded on ``pg_constraint``): safe to run multiple
        times. **Run with dry_run first** — ``ADD CONSTRAINT`` fails on a table that already violates
        it, and the dry run is what reports the offending rows.

        Param format (optional):
            "project_id=<all|N>[;dry_run]"
        """
        from ..utils.eval_binding_schema import (
            apply_eval_binding_constraints, find_duplicate_bindings,
        )

        param = kwargs.get("param", "") or ""
        project_id_filter = None
        dry_run = False
        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.warning(
                            "migrate_eval_binding_constraints: invalid project_id '%s', scanning all",
                            value)
            elif seg_lower == "dry_run":
                dry_run = True

        try:
            if project_id_filter is not None:
                project_ids = [project_id_filter]
            else:
                project_ids = [
                    p["id"] for p in (
                        self.context.rpc_manager.call.project_list(
                            filter_={"create_success": True}) or []
                    )
                ]
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_eval_binding_constraints: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        duplicates = find_duplicate_bindings(project_ids)
        if dry_run:
            # The admin task runner discards the return value, so a dry run that only returned its
            # findings would report nothing at all — and reporting them is its entire purpose.
            if duplicates:
                log.warning("migrate_eval_binding_constraints: dry run scanned %s project(s); "
                            "resolve these duplicates before the real run: %s",
                            len(project_ids), duplicates)
            else:
                log.info("migrate_eval_binding_constraints: dry run scanned %s project(s), "
                         "no duplicate bindings found — safe to apply", len(project_ids))
            return {"dry_run": True, "projects": len(project_ids), "duplicates": duplicates}
        # Skip only the projects that actually carry duplicates — `ADD CONSTRAINT` would fail on
        # those, but the clean projects in the same batch still want guarding. Reporting them up
        # front saves the operator reading an exception to learn which rows to fix.
        if duplicates:
            log.error("migrate_eval_binding_constraints: duplicate bindings must be resolved first: %s",
                      duplicates)
        eligible = [pid for pid in project_ids if pid not in duplicates]

        migrated, failed = apply_eval_binding_constraints(eligible)
        result = {"migrated": len(migrated), "failed": len(failed), "failed_projects": failed}
        if duplicates:
            result.update({"skipped": len(duplicates), "duplicates": duplicates})
        log.info("migrate_eval_binding_constraints: %s", result)
        return result

    @web.method("migrate_eval_platform_dimension_columns")
    def migrate_eval_platform_dimension_columns(self, *args, **kwargs):  # pylint: disable=W0613
        """Admin task: add allowed_engines to the platform dimension registry.

        Platform dimensions are scored by AI or Human exactly like project-tier ones, so the
        engine set belongs to the registry and is projected into every p_N.eval_dimension row.
        Only environments whose registry table was created by a pre-release build lack the
        column; fresh ones get it from create_tables (project_id=all;dry_run=false). Without it every registry read fails
        with UndefinedColumn.

        Shared-schema table, so there is no per-project loop. Idempotent
        (ADD COLUMN IF NOT EXISTS): safe to run more than once, no dry run needed.
        """
        from sqlalchemy import text  # pylint: disable=C0415

        statements = [
            f"ALTER TABLE {c.POSTGRES_SCHEMA}.eval_platform_dimension "
            "ADD COLUMN IF NOT EXISTS allowed_engines JSONB NOT NULL DEFAULT '[\"ai\"]'::jsonb",
        ]
        #
        applied = []
        #
        try:
            with db.get_session(None) as session:
                for statement in statements:
                    session.execute(text(statement))
                    applied.append(statement)
                session.commit()
        except Exception as exc:  # pylint: disable=W0703
            log.exception("migrate_eval_platform_dimension_columns: failed")
            return {"ok": False, "applied": len(applied), "error": str(exc)}
        #
        log.info("migrate_eval_platform_dimension_columns: applied %s statement(s)", len(applied))
        #
        return {"ok": True, "applied": len(applied)}

    @web.method("seed_eval_trajectory_dimensions")
    def seed_eval_trajectory_dimensions(self, *args, **kwargs):  # pylint: disable=W0613
        """Admin task: add the built-in trajectory checks to the platform dimension registry.

        Seven code-scored platform dimensions (trajectory.tool_match, .forbidden_tools,
        .tool_errors, .redundant_calls, .step_budget, .step_limit_hit, .guardrail_events; #6809
        item 5), plus the two latency dimensions performance.latency and .final_answer_time
        (performance design §3.3), and the two structure checks of the scheduled evaluation's
        health check. Their scripts ship with the plugin
        (utils/evaluation_trajectory_checks.py) and are resolved at run time, so the registry rows
        carry only the definition and meta.builtin_check.

        Idempotent. A missing entry is inserted. An entry already present has only its
        description refreshed to the plugin's wording, since that text documents the script the
        plugin ships (#7015), and the refreshed entries are resynced into the projects holding a
        copy; an admin's weight/target edits survive a re-run. A same-named entry that is *not*
        the built-in check is reported as a conflict and left alone. No dry run needed.
        """
        from ..models.eval_platform_dimension import EvalPlatformDimension  # pylint: disable=C0415
        from ..utils.evaluation_trajectory_checks import builtin_key, registry_seed  # pylint: disable=C0415
        from ..utils import eval_platform_dimension_utils as platform_dimensions  # pylint: disable=C0415

        inserted, present, updated, conflicts = [], [], [], []
        updated_uuids = []
        try:
            with db.with_project_schema_session(None) as session:
                existing = {row.name: row for row in session.query(EvalPlatformDimension).all()}
                for values in registry_seed():
                    row = existing.get(values['name'])
                    if row is None:
                        session.add(EvalPlatformDimension(**values))
                        inserted.append(values['name'])
                    elif builtin_key(row.meta) == values['meta']['builtin_check']:
                        if row.description != values['description']:
                            row.description = values['description']
                            updated.append(values['name'])
                            updated_uuids.append(str(row.uuid))
                        else:
                            present.append(values['name'])
                    else:
                        conflicts.append(values['name'])
                session.commit()
        except Exception as exc:  # pylint: disable=W0703
            log.exception("seed_eval_trajectory_dimensions: failed")
            return {"ok": False, "error": str(exc)}
        #
        # Projects copy a registry row when they attach it and are only refreshed by a resync.
        resync_failures = []
        for dimension_uuid in updated_uuids:
            try:
                resync_failures.extend(platform_dimensions.resync_dimension(dimension_uuid)['failures'])
            except Exception as exc:  # pylint: disable=W0703
                log.exception("seed_eval_trajectory_dimensions: resync of %s failed", dimension_uuid)
                resync_failures.append({"dimension_uuid": dimension_uuid, "error": str(exc)})
        #
        result = {"ok": True, "inserted": inserted, "updated": updated, "present": present,
                  "conflicts": conflicts, "resync_failures": resync_failures}
        log.info("seed_eval_trajectory_dimensions: %s", result)
        return result

    @web.method("seed_eval_health_check")
    def seed_eval_health_check(self, *args, **kwargs):  # pylint: disable=W0613
        """Admin task: add the scheduled evaluation's platform probes and dimensions.

        The probes an agent with no dataset of its own is run on, the two structure checks and
        the three AI-judged health dimensions. Also run at startup; idempotent, so a re-run only
        refreshes the plugin's own wording and resyncs the dimensions it refreshed.
        """
        from ..utils.eval_auto_service import seed_platform_health_check  # pylint: disable=C0415
        try:
            return seed_platform_health_check()
        except Exception as exc:  # pylint: disable=W0703
            log.exception("seed_eval_health_check: failed")
            return {"ok": False, "error": str(exc)}

    @web.method("reindex_eval_history_consents")
    def reindex_eval_history_consents(self, *args, **kwargs):  # pylint: disable=W0613
        """Admin task: rebuild the shared index of projects that allow evaluation from chat history.

        The admin listing reads the index; each project's own record is the source of truth. Run once
        after deploying the index, or to repair it; idempotent.
        """
        from tools import rpc_tools  # pylint: disable=E0401,C0415
        from ..utils.eval_history_consent import reindex_history_consents  # pylint: disable=C0415
        try:
            projects = rpc_tools.RpcMixin().rpc.timeout(120).project_list(filter_={"create_success": True}) or []
            result = {"ok": True, **reindex_history_consents([int(project["id"]) for project in projects])}
        except Exception as exc:  # pylint: disable=W0703
            log.exception("reindex_eval_history_consents: failed")
            return {"ok": False, "error": str(exc)}
        log.info("reindex_eval_history_consents: %s", result)
        return result

    @web.method()
    def migrate_toolkit_settings_alita_title(self, *args, **kwargs):
        """Admin task: rename 'alita_title' to 'elitea_title' inside toolkit settings JSON.

        Credential reference objects in EliteATool.settings (e.g. gitlab_configuration,
        pgvector_configuration) may still contain the legacy 'alita_title' key from
        before the EliteaAI debranding. This migration renames them to 'elitea_title'.

        Idempotent: safe to run multiple times — skips objects that already use
        'elitea_title' or don't contain 'alita_title'.

        Param format (optional):
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - dry run across all projects
            "project_id=all"          - migrate all projects
            "project_id=3"            - migrate project 3 only
        """
        from copy import deepcopy  # pylint: disable=C0415
        from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415
        from ..models.all import EliteATool  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_toolkit_settings_alita_title: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error("migrate_toolkit_settings_alita_title: project_id= is required. Format: project_id=<all|N>[;dry_run]")
            return {"migrated": 0, "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]"}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("Starting migrate_toolkit_settings_alita_title (dry_run=%s, project_id_filter=%s)", dry_run, project_id_filter)
        start_ts = time.time()
        total_migrated = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_toolkit_settings_alita_title: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']

            try:
                with db.with_project_schema_session(project_id) as session:
                    toolkits = session.query(EliteATool).all()

                    for toolkit in toolkits:
                        settings = toolkit.settings
                        if not settings:
                            continue

                        needs_update = False
                        updated_settings = deepcopy(settings)

                        for key, val in settings.items():
                            if not isinstance(val, dict) or 'alita_title' not in val:
                                continue

                            new_val = dict(val)
                            alita_value = new_val.pop('alita_title')
                            if 'elitea_title' not in new_val:
                                new_val['elitea_title'] = alita_value
                            updated_settings[key] = new_val
                            needs_update = True

                            log.info(
                                "%sproject %s, toolkit id=%s (%s): %s.alita_title -> elitea_title",
                                prefix, project_id, toolkit.id, toolkit.type, key
                            )

                        if needs_update:
                            total_migrated += 1
                            if not dry_run:
                                toolkit.settings = updated_settings
                                flag_modified(toolkit, 'settings')

                    if not dry_run:
                        session.commit()

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_toolkit_settings_alita_title: error in project %s", prefix, project_id
                )

        end_ts = time.time()
        log.info(
            "%sExiting migrate_toolkit_settings_alita_title — %s %s toolkit(s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated", total_migrated, round(end_ts - start_ts, 2)
        )
        return {"migrated": total_migrated, "dry_run": dry_run}

    @web.method()
    def migrate_jira_confluence_hosting(self, *args, **kwargs):
        """Admin task: migrate 'cloud' boolean from Jira/Confluence toolkit settings to 'hosting' field.

        This migration:
        1. Finds Jira/Confluence toolkits with 'cloud' field in settings
        2. Maps cloud boolean to hosting string: true -> "Cloud", false -> "Server"
        3. Updates the corresponding Configuration's data.hosting field
        4. Removes the 'cloud' field from toolkit settings (only after config is updated)

        Idempotent: safe to run multiple times — skips toolkits without 'cloud' field.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - dry run across all projects
            "project_id=all"          - migrate all projects
            "project_id=3"            - migrate project 3 only
        """
        from copy import deepcopy  # pylint: disable=C0415
        from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415
        from ..models.all import EliteATool  # pylint: disable=C0415

        # Import Configuration model
        try:
            from plugins.configurations.models.configuration import Configuration  # pylint: disable=C0415
        except ImportError:
            log.error("migrate_jira_confluence_hosting: configurations plugin not available")
            return {"migrated": 0, "error": "configurations plugin not available"}

        # Mapping of cloud boolean to hosting string
        CLOUD_TO_HOSTING = {True: "Cloud", False: "Server"}

        # Toolkit types and their corresponding configuration keys
        TOOLKIT_CONFIG_MAPPING = {
            "jira": "jira_configuration",
            "confluence": "confluence_configuration",
        }

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_jira_confluence_hosting: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error("migrate_jira_confluence_hosting: project_id= is required. Format: project_id=<all|N>[;dry_run]")
            return {"migrated": 0, "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]"}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("Starting migrate_jira_confluence_hosting (dry_run=%s, project_id_filter=%s)", dry_run, project_id_filter)
        start_ts = time.time()

        # Track migration results
        results = {
            "migrated_toolkits": 0,
            "migrated_configurations": 0,
            "skipped_toolkits": 0,
            "failed_projects": 0,
            "errors": []
        }

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_jira_confluence_hosting: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']

            try:
                with db.with_project_schema_session(project_id) as session:
                    # Find all Jira/Confluence toolkits
                    toolkits = session.query(EliteATool).filter(
                        EliteATool.type.in_(TOOLKIT_CONFIG_MAPPING.keys())
                    ).all()

                    for toolkit in toolkits:
                        settings = toolkit.settings or {}

                        # Check if toolkit has 'cloud' field
                        if 'cloud' not in settings:
                            results["skipped_toolkits"] += 1
                            continue

                        cloud_value = settings.get('cloud')
                        hosting_value = CLOUD_TO_HOSTING.get(cloud_value)

                        if hosting_value is None:
                            log.warning(
                                "%sproject %s, toolkit id=%s (%s): invalid 'cloud' value %s, skipping",
                                prefix, project_id, toolkit.id, toolkit.type, cloud_value
                            )
                            results["skipped_toolkits"] += 1
                            continue

                        # Get configuration key for this toolkit type
                        config_key = TOOLKIT_CONFIG_MAPPING.get(toolkit.type)
                        if not config_key:
                            results["skipped_toolkits"] += 1
                            continue

                        # Get configuration reference from toolkit settings
                        config_ref = settings.get(config_key)
                        if not config_ref:
                            results["skipped_toolkits"] += 1
                            continue

                        elitea_title = config_ref.get('elitea_title')
                        is_private = config_ref.get('private', True)

                        if not elitea_title:
                            results["skipped_toolkits"] += 1
                            continue

                        # Determine which project's configuration to update
                        config_project_id = project_id if is_private else project_id

                        # Find and update the configuration
                        config_updated = False
                        try:
                            with db.with_project_schema_session(config_project_id) as config_session:
                                configuration = config_session.query(Configuration).filter(
                                    Configuration.elitea_title == elitea_title
                                ).first()

                                if not configuration:
                                    log.warning(
                                        "%sproject %s, toolkit id=%s: configuration '%s' not found",
                                        prefix, project_id, toolkit.id, elitea_title
                                    )
                                    results["skipped_toolkits"] += 1
                                    continue

                                config_data = configuration.data or {}
                                old_hosting = config_data.get('hosting')

                                log.info(
                                    "%sproject %s, toolkit id=%s (%s): cloud=%s -> hosting=%s (config '%s': %s -> %s)",
                                    prefix, project_id, toolkit.id, toolkit.type, cloud_value, hosting_value,
                                    elitea_title, old_hosting, hosting_value
                                )

                                if not dry_run:
                                    # Update configuration hosting
                                    new_config_data = dict(config_data)
                                    new_config_data['hosting'] = hosting_value
                                    configuration.data = new_config_data
                                    flag_modified(configuration, 'data')
                                    config_session.commit()

                                config_updated = True
                                results["migrated_configurations"] += 1

                        except Exception as e:  # pylint: disable=W0703
                            log.exception(
                                "%smigrate_jira_confluence_hosting: error updating config for toolkit %s",
                                prefix, toolkit.id
                            )
                            results["errors"].append({
                                "project_id": project_id,
                                "toolkit_id": toolkit.id,
                                "error": str(e)
                            })
                            continue

                        if config_updated:
                            if not dry_run:
                                # Remove 'cloud' field from toolkit settings
                                new_settings = deepcopy(settings)
                                del new_settings['cloud']
                                toolkit.settings = new_settings
                                flag_modified(toolkit, 'settings')

                            results["migrated_toolkits"] += 1

                    if not dry_run:
                        session.commit()

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_jira_confluence_hosting: error in project %s", prefix, project_id
                )
                results["failed_projects"] += 1

        end_ts = time.time()
        log.info(
            "%sExiting migrate_jira_confluence_hosting — %s %s toolkit(s), %s config(s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated",
            results["migrated_toolkits"], results["migrated_configurations"],
            round(end_ts - start_ts, 2)
        )

        return {
            "migrated_toolkits": results["migrated_toolkits"],
            "migrated_configurations": results["migrated_configurations"],
            "skipped_toolkits": results["skipped_toolkits"],
            "failed_projects": results["failed_projects"],
            "errors": results["errors"],
            "dry_run": dry_run
        }

    @web.method()
    def migrate_confluence_api_version(self, *args, **kwargs):
        """Admin task (Bug #5357): rewrite legacy Confluence ``api_version='3'``
        to ``'2'`` in toolkit settings.

        Background:
            The Confluence toolkit's ``api_version`` Literal was renumbered in
            elitea-sdk commit d99ff5a (EL-5179):

                old ['Auto', '2', '3']   ->   new ['Auto', '1', '2']

            Toolkits saved with ``api_version='3'`` (old Cloud V3) now fail
            Pydantic ``Literal`` validation with "Input should be 'Auto', '1'
            or '2'". This task rewrites those rows to ``'2'`` (Cloud V2), which
            is the equivalent value under the new schema.

            Scope is intentionally limited to the unambiguous ``'3' -> '2'``
            case. The ``'2'`` value is left untouched because it is valid under
            the new schema and cannot be safely disambiguated from its old
            Server-V2 meaning at the row level.

        Idempotent: safe to re-run. Already-migrated rows have no ``'3'`` left
        to rewrite and are skipped.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - dry run across all projects
            "project_id=all"          - migrate all projects
            "project_id=3"            - migrate project 3 only

        Always run with dry_run first to verify expected changes.
        """
        from copy import deepcopy  # pylint: disable=C0415
        from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415
        from ..models.all import EliteATool  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_confluence_api_version: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error(
                "migrate_confluence_api_version: project_id= is required. "
                "Format: project_id=<all|N>[;dry_run]"
            )
            return {
                "migrated": 0,
                "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]",
            }

        prefix = "[DRY RUN] " if dry_run else ""
        log.info(
            "Starting migrate_confluence_api_version (dry_run=%s, project_id_filter=%s)",
            dry_run, project_id_filter,
        )
        start_ts = time.time()

        total_migrated = 0
        failed_projects = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_confluence_api_version: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']

            try:
                with db.with_project_schema_session(project_id) as session:
                    toolkits = session.query(EliteATool).filter(
                        EliteATool.type == 'confluence'
                    ).all()

                    any_changed = False

                    for toolkit in toolkits:
                        settings = toolkit.settings or {}
                        if settings.get('api_version') != '3':
                            continue

                        log.info(
                            "%sproject %s, toolkit id=%s (confluence) name='%s': "
                            "api_version '3' -> '2'",
                            prefix, project_id, toolkit.id, toolkit.name,
                        )

                        if not dry_run:
                            new_settings = deepcopy(settings)
                            new_settings['api_version'] = '2'
                            toolkit.settings = new_settings
                            flag_modified(toolkit, 'settings')
                            any_changed = True

                        total_migrated += 1

                    if any_changed and not dry_run:
                        session.commit()

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_confluence_api_version: error in project %s", prefix, project_id
                )
                failed_projects += 1

        end_ts = time.time()
        log.info(
            "%sExiting migrate_confluence_api_version — %s %s toolkit(s) "
            "(failed projects: %s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated", total_migrated,
            failed_projects, round(end_ts - start_ts, 2),
        )
        return {
            "migrated": total_migrated,
            "failed_projects": failed_projects,
            "dry_run": dry_run,
        }

    @web.method()
    def migrate_toolkit_settings_fields(self, *args, **kwargs):
        """Admin task: backfill/rename keys in EliteATool.settings for a given
        toolkit type.

        Generic replacement for one-off "rename this Confluence/Jira/whatever
        settings field" tasks (e.g. Issue #5997: Confluence ``space`` ->
        ``space_key``). Reusable for any future settings-key rename by
        passing the toolkit type and an old->new field mapping in the param
        string — no new code required.

        For each mapping ``old_key>new_key``, a toolkit row is migrated when
        ``old_key`` is present in its settings and ``new_key`` is not. The
        value is copied (not moved) from ``old_key`` to ``new_key``; ``old_key``
        is intentionally left in place for backward compatibility with any
        code/config still reading the legacy key.

        Param format:
            "<toolkit_type>;<old_key>>' + '<new_key>[,<old_key2>>'+'<new_key2>...];project_id=<all|N>[;dry_run]"

            (i.e. toolkit type, then one or more comma-separated
            ``old_key>new_key`` mappings, then project_id, then optional dry_run)

        Examples:
            "confluence;space>space_key;project_id=all;dry_run"
                Dry run across all projects, confluence toolkits:
                backfill settings.space_key from settings.space

            "confluence;space>space_key;project_id=all"
                Same, applied for real

            "jira;old_field>new_field;project_id=34"
                Project 34 only, jira toolkits: backfill new_field from old_field

            "github;field_a>field_1,field_b>field_2;project_id=all"
                All projects, github toolkits: backfill two fields at once

        Idempotent: safe to re-run. Rows that already have the new key (or
        never had the old key) are skipped.

        Guardrails:
            - ``old_key`` must differ from ``new_key`` (rejected otherwise).
            - Neither key may be one of the reserved settings keys that have
              special meaning elsewhere (``RESERVED_SETTINGS_KEYS`` below,
              e.g. ``toolkit``, ``provider``, ``selected_tools``) — those are
              owned by other migrations/loader code and must not be touched
              by a generic field rename.
            - Neither key may look like a secret (``SECRET_KEY_PATTERN``
              below, e.g. anything containing ``password``/``token``/
              ``secret``/``api_key``/``credential``/``auth``). This task
              copies values verbatim into logs/return payloads and is not a
              safe path for secret-bearing fields; use a dedicated,
              Vault-aware migration (see ``migrate_provider_hub_secrets``)
              for those instead.
            - The response always includes ``toolkits_scanned`` per project
              so a mistyped ``toolkit_type`` (0 rows matched) is obvious in
              dry-run output rather than looking identical to "nothing to do".

        Note: only the set of migrated *key names* is ever logged, never the
        values themselves, since this is a generic task that could in
        principle be pointed at any settings field.

        Always run with dry_run first to verify expected changes.
        """
        import re  # pylint: disable=C0415
        from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415
        from ..models.all import EliteATool  # pylint: disable=C0415

        RESERVED_SETTINGS_KEYS = {"toolkit", "provider", "selected_tools", "type"}
        SECRET_KEY_PATTERN = re.compile(
            r"password|token|secret|api_key|apikey|credential|auth", re.IGNORECASE
        )

        param = kwargs.get("param", "") or ""
        segments = [s.strip() for s in param.split(";")]

        toolkit_type = segments[0].strip() if segments else ""
        if not toolkit_type:
            log.error(
                "migrate_toolkit_settings_fields: toolkit_type is required. "
                "Format: <toolkit_type>;<old_key>>'<new_key>[,...];project_id=<all|N>[;dry_run]"
            )
            return {"migrated": 0, "error": "toolkit_type is required (first ';'-separated segment)"}

        field_mapping_raw = segments[1].strip() if len(segments) > 1 else ""
        field_mapping = {}
        for mapping in [m.strip() for m in field_mapping_raw.split(",") if m.strip()]:
            if ">" not in mapping:
                log.error("migrate_toolkit_settings_fields: invalid mapping '%s', expected 'old_key>new_key'", mapping)
                return {"migrated": 0, "error": f"invalid mapping '{mapping}', expected 'old_key>new_key'"}
            old_key, new_key = (part.strip() for part in mapping.split(">", 1))
            if not old_key or not new_key:
                log.error("migrate_toolkit_settings_fields: invalid mapping '%s'", mapping)
                return {"migrated": 0, "error": f"invalid mapping '{mapping}'"}
            if old_key == new_key:
                log.error("migrate_toolkit_settings_fields: old_key and new_key must differ ('%s')", mapping)
                return {"migrated": 0, "error": f"old_key and new_key must differ: '{mapping}'"}
            reserved_hit = {old_key, new_key} & RESERVED_SETTINGS_KEYS
            if reserved_hit:
                log.error(
                    "migrate_toolkit_settings_fields: '%s' is a reserved settings key and cannot "
                    "be used in a generic field rename", reserved_hit,
                )
                return {
                    "migrated": 0,
                    "error": f"reserved settings key(s) not allowed: {sorted(reserved_hit)}",
                }
            secret_hit = {
                key for key in (old_key, new_key) if SECRET_KEY_PATTERN.search(key)
            }
            if secret_hit:
                log.error(
                    "migrate_toolkit_settings_fields: '%s' looks like a secret-bearing key and "
                    "is not allowed in a generic field rename", secret_hit,
                )
                return {
                    "migrated": 0,
                    "error": f"secret-like settings key(s) not allowed: {sorted(secret_hit)}",
                }
            field_mapping[old_key] = new_key

        if not field_mapping:
            log.error(
                "migrate_toolkit_settings_fields: at least one 'old_key>new_key' mapping is required"
            )
            return {"migrated": 0, "error": "at least one 'old_key>new_key' mapping is required"}

        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in segments[2:]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_toolkit_settings_fields: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error(
                "migrate_toolkit_settings_fields: project_id= is required. "
                "Format: <toolkit_type>;<old_key>>'<new_key>[,...];project_id=<all|N>[;dry_run]"
            )
            return {
                "migrated": 0,
                "error": "project_id= is required. Format: <toolkit_type>;<old_key>>'<new_key>[,...];project_id=<all|N>[;dry_run]",
            }

        prefix = "[DRY RUN] " if dry_run else ""
        log.info(
            "Starting migrate_toolkit_settings_fields (toolkit_type=%s, field_mapping=%s, "
            "dry_run=%s, project_id_filter=%s)",
            toolkit_type, field_mapping, dry_run, project_id_filter,
        )
        start_ts = time.time()

        total_migrated = 0
        total_scanned = 0
        failed_projects = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_toolkit_settings_fields: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']

            try:
                with db.with_project_schema_session(project_id) as session:
                    toolkits = session.query(EliteATool).filter(
                        EliteATool.type == toolkit_type
                    ).all()
                    total_scanned += len(toolkits)

                    project_pending_count = 0

                    for toolkit in toolkits:
                        settings = toolkit.settings or {}
                        pending = {
                            new_key: settings[old_key]
                            for old_key, new_key in field_mapping.items()
                            if old_key in settings and new_key not in settings
                        }
                        if not pending:
                            continue

                        log.info(
                            "%sproject %s, toolkit id=%s (%s) name='%s': backfilling keys %s",
                            prefix, project_id, toolkit.id, toolkit_type, toolkit.name,
                            sorted(pending.keys()),
                        )

                        if not dry_run:
                            # Shallow copy is sufficient: only new top-level keys are
                            # added, existing nested values are never mutated in place.
                            new_settings = dict(settings)
                            new_settings.update(pending)
                            toolkit.settings = new_settings
                            flag_modified(toolkit, 'settings')

                        project_pending_count += 1

                    if dry_run:
                        total_migrated += project_pending_count
                    elif project_pending_count:
                        session.commit()
                        total_migrated += project_pending_count

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_toolkit_settings_fields: error in project %s", prefix, project_id
                )
                failed_projects += 1

        end_ts = time.time()
        if total_scanned == 0:
            log.warning(
                "migrate_toolkit_settings_fields: no toolkits of type '%s' were found — "
                "check for a typo in toolkit_type", toolkit_type,
            )
        log.info(
            "%sExiting migrate_toolkit_settings_fields — %s %s toolkit(s) out of %s scanned "
            "(failed projects: %s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated", total_migrated,
            total_scanned, failed_projects, round(end_ts - start_ts, 2),
        )
        return {
            "migrated": total_migrated,
            "toolkits_scanned": total_scanned,
            "failed_projects": failed_projects,
            "dry_run": dry_run,
        }

    @web.method()
    def migrate_mcp_client_secrets(self, *args, **kwargs):
        """Admin task: vault-wrap plain-text client_secret in MCP toolkit settings.

        Finds all MCP toolkits (type == 'mcp' or type starting with 'mcp_') whose
        settings contain a plain-text client_secret value (not yet wrapped as a
        {{secret.xxx}} Vault reference) and stores the value in Vault, replacing the
        plain text with the reference.

        Idempotent: safe to run multiple times — skips toolkits whose client_secret
        is already a Vault reference or is absent.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - preview what would be migrated (no changes)
            "project_id=all"          - migrate all projects
            "project_id=3"            - migrate project 3 only

        Always run with dry_run first to verify expected changes.
        """
        from copy import deepcopy  # pylint: disable=C0415
        from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415
        from tools import db, SecretString, VaultClient  # pylint: disable=C0415
        from ..models.all import EliteATool  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_mcp_client_secrets: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error(
                "migrate_mcp_client_secrets: project_id= is required. "
                "Format: project_id=<all|N>[;dry_run]"
            )
            return {"migrated": 0, "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]"}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info(
            "Starting migrate_mcp_client_secrets (dry_run=%s, project_id_filter=%s)",
            dry_run, project_id_filter,
        )
        start_ts = time.time()
        total_migrated = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_mcp_client_secrets: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']
            log.info("%smigrate_mcp_client_secrets: scanning project %s", prefix, project_id)

            try:
                with db.with_project_schema_session(project_id) as session:
                    toolkits = session.query(EliteATool).filter(
                        EliteATool.type.like('mcp%')
                    ).all()

                    if not toolkits:
                        continue

                    vault_client = None
                    any_changed = False

                    for toolkit in toolkits:
                        # Only process types == 'mcp' or starting with 'mcp_'
                        if toolkit.type != 'mcp' and not toolkit.type.startswith('mcp_'):
                            continue

                        settings = toolkit.settings or {}
                        client_secret = settings.get('client_secret')

                        if not client_secret or not isinstance(client_secret, str):
                            continue

                        if SecretString._secret_pattern.match(client_secret):
                            log.info(
                                "%smigrate_mcp_client_secrets: project %s, toolkit id=%s (%s): "
                                "client_secret already vaulted, skipping",
                                prefix, project_id, toolkit.id, toolkit.type,
                            )
                            continue

                        log.info(
                            "%smigrate_mcp_client_secrets: project %s, toolkit id=%s (%s) "
                            "name='%s': wrapping plain-text client_secret into Vault",
                            prefix, project_id, toolkit.id, toolkit.type, toolkit.name,
                        )

                        total_migrated += 1

                        if not dry_run:
                            if vault_client is None:
                                vault_client = VaultClient(project=project_id)
                            s = SecretString(client_secret)
                            s.vault_client = vault_client
                            vault_ref = s.store_secret()

                            new_settings = deepcopy(settings)
                            new_settings['client_secret'] = vault_ref
                            toolkit.settings = new_settings
                            flag_modified(toolkit, 'settings')
                            any_changed = True

                    if any_changed and not dry_run:
                        session.commit()

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_mcp_client_secrets: error in project %s", prefix, project_id
                )

        end_ts = time.time()
        log.info(
            "%sExiting migrate_mcp_client_secrets — %s %s MCP toolkit(s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated",
            total_migrated, round(end_ts - start_ts, 2),
        )
        return {"migrated": total_migrated, "dry_run": dry_run}

    @web.method()
    def migrate_toolkit_secrets(self, *args, **kwargs):
        """Admin task: move cleartext secrets in toolkit settings to Vault (#7779).

        Scans `elitea_tools` and the legacy `alita_tools` of every project. Fields to vault come from the toolkit
        schema (`secret: true`) plus the MCP extras in utils/toolkit_secrets.py. Raw values are stored in Vault and
        replaced by `{{secret.*}}` references. Anything that looks like a credential but is not a known secret field
        (e.g. `headers.Authorization`, a URL with a password) is listed in `manual_review` and left untouched.

        Idempotent and resumable: references are skipped, each project is committed on its own, so an interrupted
        run is simply started again. A row edited while the task ran is not overwritten: it is listed in
        `skipped_changed` and picked up by the next run. The result and the logs hold project / table / id / type / field only, never
        a value; the `migrated` list is what owners need to rotate.

        Param format:
            "project_id=<all|N>[;dry_run]"   (`projects=` is accepted too)

        Always run with dry_run first.
        """
        from sqlalchemy import text  # pylint: disable=C0415
        from tools import SecretString, VaultClient  # pylint: disable=C0415
        from ..utils.application_tools import find_toolkit_schema_by_type_everywhere  # pylint: disable=C0415
        from ..utils.toolkit_secrets import migrate_settings, secret_fields_for  # pylint: disable=C0415
        import json  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run, project_id_filter, project_id_found = False, None, False
        for seg in [s.strip() for s in param.split(";")]:
            key, _, value = seg.partition("=")
            if key.strip().lower() in ("project_id", "projects"):   # the Admin UI hint sends `projects=`
                project_id_found = True
                value = value.strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        return {"error": f"invalid project_id: '{value}'"}
            elif seg.lower() == "dry_run":
                dry_run = True
        if not project_id_found:
            return {"error": "project_id= is required. Format: project_id=<all|N>[;dry_run]"}

        try:
            projects = [{"id": project_id_filter}] if project_id_filter is not None \
                else self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_toolkit_secrets: failed to list projects")
            return {"error": "failed to list projects"}

        migrated, manual_review, skipped, failed_projects = [], [], [], []
        for project in projects:
            project_id = project["id"]
            schema = f"p_{int(project_id)}"
            project_migrated, project_review, project_skipped, updates = [], [], [], []
            vault_client = None
            fields_by_type = {}

            def store(value):
                nonlocal vault_client
                if vault_client is None:
                    vault_client = VaultClient(project=project_id)
                secret = SecretString(value)
                secret.vault_client = vault_client
                return secret.store_secret()

            try:
                with db.with_project_schema_session(project_id) as session:
                    for table in ("elitea_tools", "alita_tools"):
                        exists = session.execute(
                            text("SELECT 1 FROM information_schema.tables WHERE table_schema = :s AND table_name = :t"),
                            {"s": schema, "t": table},
                        ).first()
                        if not exists:
                            continue
                        rows = session.execute(text(f"SELECT id, type, settings, name, author_id FROM {schema}.{table}")).all()
                        for row_id, type_, settings, name, author_id in rows:
                            if not isinstance(settings, dict):
                                project_review.append({"project_id": project_id, "table": table, "id": row_id,
                                                       "type": type_, "name": name, "author_id": author_id,
                                                       "field": "<settings>"})
                                continue
                            if type_ not in fields_by_type:
                                try:
                                    tk, _ = find_toolkit_schema_by_type_everywhere(type_, project_id, None)
                                except Exception:  # pylint: disable=W0703
                                    tk = None
                                fields_by_type[type_] = secret_fields_for(type_, tk)
                            result = migrate_settings(type_, settings, fields_by_type[type_], store, dry_run=dry_run)
                            where = {"project_id": project_id, "table": table, "id": row_id, "type": type_,
                                     "name": name, "author_id": author_id}   # who to ask; never a value
                            project_migrated += [{**where, "field": f} for f in result["migrated"]]
                            project_review += [{**where, "field": f} for f in result["review"]]
                            if result["migrated"] and not dry_run:
                                updates.append((table, row_id, settings, result["settings"], where, result["migrated"]))
                    for table, row_id, old_settings, new_settings, where, fields in updates:
                        # Only if the row is still what the scan read: a toolkit edited meanwhile keeps its edit
                        changed = session.execute(
                            text(f"UPDATE {schema}.{table} SET settings = CAST(:new AS jsonb) "
                                 f"WHERE id = :id AND settings = CAST(:old AS jsonb)"),
                            {"new": json.dumps(new_settings), "old": json.dumps(old_settings), "id": row_id},
                        ).rowcount
                        if changed == 0:
                            project_migrated = [m for m in project_migrated
                                                if not (m["table"] == table and m["id"] == row_id)]
                            project_skipped += [{**where, "field": f} for f in fields]
                    if updates:
                        session.commit()
            except Exception:  # pylint: disable=W0703
                log.exception("migrate_toolkit_secrets: project %s failed, rolled back", project_id)
                failed_projects.append(project_id)
                continue
            migrated += project_migrated
            manual_review += project_review
            skipped += project_skipped

        log.info(
            "%smigrate_toolkit_secrets: %s field(s) %s, %s for manual review, %s failed project(s)",
            "[DRY RUN] " if dry_run else "", len(migrated), "to migrate" if dry_run else "migrated",
            len(manual_review), len(failed_projects),
        )
        return {"dry_run": dry_run, "migrated": migrated, "manual_review": manual_review,
                "skipped_changed": skipped, "failed_projects": failed_projects}

    @web.method()
    def chat_cleanup_dup_msgs(self, *args, **kwargs):
        """Admin task: remove duplicate message groups from a single conversation.

        Detects adjacent messages with identical role and content, keeps the
        highest-ID copy and removes the rest.  Remaps reply_to_id on surviving
        messages before deletion, then resets context_analytics.

        Dry-run is ON by default — pass dry_run=false to actually mutate.

        Param format:
            "project_id=<N>;conversation_id=<id_or_uuid>[;dry_run=false]"

        Examples:
            "project_id=27;conversation_id=43"                - dry run (default)
            "project_id=27;conversation_id=43;dry_run=false"  - live run
            "project_id=27;conversation_id=a1b2c3d4-..."      - lookup by UUID
        """
        from tools import db  # pylint: disable=C0415
        from ..models.message_group import ConversationMessageGroup  # pylint: disable=C0415
        from ..models.message_items.text import TextMessageItem  # pylint: disable=C0415
        from ..models.conversation import Conversation  # pylint: disable=C0415
        from ..utils.context_analytics import update_conversation_meta  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = True
        project_id = None
        conversation_arg = None

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                try:
                    project_id = int(seg[len("project_id="):].strip())
                except ValueError:
                    log.error("chat_cleanup_dup_msgs: invalid project_id in param: %s", param)
                    return {"error": "invalid project_id"}
            elif seg_lower.startswith("conversation_id="):
                conversation_arg = seg[len("conversation_id="):].strip()
            elif seg_lower.startswith("dry_run="):
                dry_run = seg_lower[len("dry_run="):].strip() != "false"

        if project_id is None or not conversation_arg:
            log.error(
                "chat_cleanup_dup_msgs: missing required params. "
                "Format: project_id=<N>;conversation_id=<id_or_uuid>[;dry_run=false]"
            )
            return {"error": "missing project_id or conversation_id"}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info(
            "%sStarting chat_cleanup_dup_msgs (project_id=%s, conversation=%s, dry_run=%s)",
            prefix, project_id, conversation_arg, dry_run,
        )
        start_ts = time.time()

        try:
            result = _run_chat_cleanup_dup_msgs(
                project_id, conversation_arg, dry_run, prefix,
                db, ConversationMessageGroup, TextMessageItem,
                Conversation, update_conversation_meta,
            )
        except Exception:  # pylint: disable=W0703
            log.exception("%schat_cleanup_dup_msgs: unhandled exception", prefix)
            result = {"error": "unhandled exception"}

        end_ts = time.time()
        log.info("%sExiting chat_cleanup_dup_msgs (duration = %ss)", prefix, round(end_ts - start_ts, 2))
        return result

    @web.method()
    def cleanup_oversized_message_meta(self, *args, **kwargs):
        """Admin task: find and prune oversized chat_message_group.meta JSONB blobs.

        A tool result containing large content (e.g. a binary file dumped into an
        error message) can be persisted into a message group's meta, producing
        multi-MB rows. Loading such a conversation serializes the whole blob and
        stalls the gevent hub, freezing the platform. This task detects oversized
        rows and prunes the offending top-level keys, preserving the rest of meta.

        SAFETY: the oversized meta value is NEVER loaded into memory. Detection and
        pruning happen entirely SQL-side (length(meta::text), jsonb_each, meta-key
        removal), so running this task cannot itself trigger the freeze.

        Dry-run is ON by default — pass dry_run=false to actually prune.

        Param format:
            "project_id=<all|N>;threshold_bytes=<N>;per_key_bytes=<N>;dry_run=false"

        Defaults: project_id=all, threshold_bytes=1000000 (1 MB row total),
        per_key_bytes=262144 (256 KB per key), dry_run=true.

        Examples:
            ""                                          - dry-run census, all projects
            "project_id=3"                              - dry-run census, project 3 only
            "project_id=3;dry_run=false"                - prune oversized rows in project 3
            "project_id=all;threshold_bytes=500000;dry_run=false"  - prune across all projects
        """
        import datetime  # pylint: disable=C0415
        import json  # pylint: disable=C0415
        from sqlalchemy import text  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = True
        project_id_filter = None
        threshold_bytes = 1_000_000
        per_key_bytes = 262_144

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.warning(
                            "cleanup_oversized_message_meta: invalid project_id '%s', scanning all",
                            value,
                        )
            elif seg_lower.startswith("threshold_bytes="):
                try:
                    threshold_bytes = int(seg[len("threshold_bytes="):].strip())
                except ValueError:
                    log.warning("cleanup_oversized_message_meta: invalid threshold_bytes, using default")
            elif seg_lower.startswith("per_key_bytes="):
                try:
                    per_key_bytes = int(seg[len("per_key_bytes="):].strip())
                except ValueError:
                    log.warning("cleanup_oversized_message_meta: invalid per_key_bytes, using default")
            elif seg_lower.startswith("dry_run="):
                dry_run = seg_lower[len("dry_run="):].strip() != "false"

        prefix = "[DRY RUN] " if dry_run else ""
        log.info(
            "%sStarting cleanup_oversized_message_meta (project_id=%s, threshold_bytes=%s, "
            "per_key_bytes=%s, dry_run=%s)",
            prefix, project_id_filter if project_id_filter is not None else "all",
            threshold_bytes, per_key_bytes, dry_run,
        )
        start_ts = time.time()

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("cleanup_oversized_message_meta: failed to list projects")
            return {"error": "failed to list projects"}

        projects_scanned = 0
        groups_flagged = 0
        groups_pruned = 0
        by_project = {}

        for project in projects:
            project_id = project["id"]
            table = f"p_{project_id}.chat_message_group"
            proj_flagged = 0
            proj_pruned = 0
            details = []

            try:
                with db.with_project_schema_session(project_id) as session:
                    # Step A — detect. Reads only the SIZE of meta, never the value.
                    flagged_rows = session.execute(
                        text(
                            f"SELECT id, conversation_id, length(meta::text) AS meta_size "  # nosec B608
                            f"FROM {table} "
                            f"WHERE length(meta::text) > :threshold "
                            f"ORDER BY meta_size DESC"
                        ),
                        {"threshold": threshold_bytes},
                    ).fetchall()

                    projects_scanned += 1

                    for row in flagged_rows:
                        group_id = row.id
                        conversation_id = row.conversation_id
                        meta_size = row.meta_size

                        # Per-key sizes — jsonb_each + length evaluated server-side;
                        # only (key, size) pairs return, never the values.
                        key_rows = session.execute(
                            text(
                                f"SELECT key, length(value::text) AS key_size "  # nosec B608
                                f"FROM {table}, jsonb_each(meta) "
                                f"WHERE id = :row_id AND length(value::text) > :per_key"
                            ),
                            {"row_id": group_id, "per_key": per_key_bytes},
                        ).fetchall()

                        oversized_keys = [k.key for k in key_rows]
                        if not oversized_keys:
                            # Row is large but no single key exceeds per_key_bytes;
                            # report it but do not prune (no clear offender).
                            log.warning(
                                "%scleanup_oversized_message_meta: project %s group %s "
                                "(conversation %s) meta_size=%s but no key over per_key_bytes=%s",
                                prefix, project_id, group_id, conversation_id, meta_size, per_key_bytes,
                            )
                            continue

                        proj_flagged += 1
                        groups_flagged += 1
                        sizes = {k.key: k.key_size for k in key_rows}
                        details.append({
                            "conversation_id": conversation_id,
                            "group_id": group_id,
                            "meta_size": meta_size,
                            "oversized_keys": sizes,
                        })
                        log.info(
                            "%scleanup_oversized_message_meta: project %s group %s "
                            "(conversation %s) meta_size=%s oversized_keys=%s",
                            prefix, project_id, group_id, conversation_id, meta_size, sizes,
                        )

                        # Step B — prune (only when not dry-run). Built server-side,
                        # blob never enters Python.
                        if not dry_run:
                            marker = json.dumps({
                                "keys": oversized_keys,
                                "sizes_bytes": sizes,
                                "reason": "oversized meta pruned by cleanup_oversized_message_meta",
                                "pruned_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                            })
                            session.execute(
                                text(
                                    f"UPDATE {table} "  # nosec B608
                                    f"SET meta = (meta - CAST(:keys AS text[])) "
                                    f"           || jsonb_build_object('_pruned_keys', CAST(:marker AS jsonb)) "
                                    f"WHERE id = :row_id"
                                ),
                                {
                                    "keys": oversized_keys,
                                    "marker": marker,
                                    "row_id": group_id,
                                },
                            )
                            proj_pruned += 1
                            groups_pruned += 1

                    if not dry_run and proj_pruned:
                        session.commit()

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%scleanup_oversized_message_meta: error in project %s", prefix, project_id
                )
                continue

            if proj_flagged:
                by_project[project_id] = {
                    "flagged": proj_flagged,
                    "pruned": proj_pruned,
                    "details": details,
                }

        end_ts = time.time()
        log.info(
            "%sExiting cleanup_oversized_message_meta — scanned=%s flagged=%s pruned=%s "
            "(duration = %ss)",
            prefix, projects_scanned, groups_flagged, groups_pruned, round(end_ts - start_ts, 2),
        )
        return {
            "dry_run": dry_run,
            "projects_scanned": projects_scanned,
            "groups_flagged": groups_flagged,
            "groups_pruned": groups_pruned,
            "by_project": by_project,
        }

    @web.method()
    def migrate_legacy_pipeline_schedules(self, *args, **kwargs):
        """Admin task: move legacy pipeline schedule triggers to schedule rows (EL-7011).

        A dry run by default: only dry_run=false writes. Idempotent: a moved version has no legacy trigger.
        A project that fails is reported under errors and the next project runs.

        Param format:
            "project_id=<all|N>[;dry_run=false]"

        Examples:
            "project_id=all"                - dry run across all projects
            "project_id=3;dry_run=false"    - migrate project 3 only
        """
        # Imported here: the module needs the running plugin (database, claim helpers)
        from ..utils.legacy_schedule_migration import migrate_project, parse_task_params

        try:
            spec, dry_run = parse_task_params(kwargs.get("param", "") or "")
            project_ids = resolve_target_project_ids(spec)
        except ValueError as exc:
            log.error("migrate_legacy_pipeline_schedules: %s", exc)
            return {"error": str(exc)}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("%sStarting migrate_legacy_pipeline_schedules (projects=%s)", prefix, len(project_ids))
        # system_user_schedules_left is 0 by construction: every migrated row uses a delegation principal (R2.6)
        report = {"dry_run": dry_run, "projects": [], "errors": [], "system_user_schedules_left": 0}
        for project_id in project_ids:
            try:
                report["projects"].append(migrate_project(project_id, dry_run))
            except Exception as exc:  # noqa: BLE001 - one failing project must not stop the others (R1.3)
                log.exception("migrate_legacy_pipeline_schedules: error in project %s", project_id)
                report["errors"].append({"project_id": project_id, "error": str(exc)})
        # Counts only: the full report (with every original trigger) goes back to the caller
        counts = [
            (p.get("project_id"), p.get("found", 0), p.get("migrated_enabled", 0),
             len(p.get("migrated_disabled", [])), len(p.get("errors", [])))
            for p in report["projects"]
        ]
        log.info(
            "%sExiting migrate_legacy_pipeline_schedules — (project, found, enabled, disabled, errors)=%s "
            "failed_projects=%s",
            prefix, counts, len(report["errors"]),
        )
        return report

    @web.method()
    def migrate_legacy_index_schedules(self, *args, **kwargs):
        """Admin task: move legacy index schedules (toolkit `indexes_meta`) to schedule rows.

        A dry run by default: only dry_run=false writes. Idempotent: a moved key is gone from the toolkit JSON.
        A project that fails is reported under errors and the next project runs.

        Param format:
            "project_id=<all|N>[;dry_run=false]"
        """
        # Imported here: the module needs the running plugin (database, owner checks)
        from ..utils.legacy_index_schedule_migration import migrate_index_project
        from ..utils.legacy_schedule_migration import parse_task_params

        try:
            spec, dry_run = parse_task_params(kwargs.get("param", "") or "")
            project_ids = resolve_target_project_ids(spec)
        except ValueError as exc:
            log.error("migrate_legacy_index_schedules: %s", exc)
            return {"error": str(exc)}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("%sStarting migrate_legacy_index_schedules (projects=%s)", prefix, len(project_ids))
        report = {"dry_run": dry_run, "projects": [], "errors": []}
        for project_id in project_ids:
            try:
                report["projects"].append(migrate_index_project(project_id, dry_run))
            except Exception:  # noqa: BLE001 - one failing project must not stop the others
                log.exception("migrate_legacy_index_schedules: error in project %s", project_id)
                report["errors"].append({"project_id": project_id, "error": "the project could not be migrated; see the log"})
        # Counts only: the full report goes back to the caller
        counts = [
            (p.get("project_id"), p.get("found", 0), p.get("migrated_enabled", 0),
             len(p.get("migrated_paused", [])), len(p.get("held", [])), len(p.get("errors", [])))
            for p in report["projects"]
        ]
        log.info(
            "%sExiting migrate_legacy_index_schedules — (project, found, enabled, paused, held, errors)=%s "
            "failed_projects=%s",
            prefix, counts, len(report["errors"]),
        )
        return report

    @web.method()
    def backfill_legacy_trace_steps(self, *args, **kwargs):
        """Backfill legacy meta.tool_calls/thinking_steps into message_trace_step.

        Param: "project_ids=<all|N|lo-hi>;cutoff_days=<180|all>;dry_run=<true|false>;batch_size=<int>"
        (dry_run defaults true, batch_size defaults 400).
        """
        raw_param = kwargs.get("param", "") or ""
        try:
            parsed = parse_backfill_params(raw_param)
        except ValueError as exc:
            log.error("backfill_legacy_trace_steps: invalid params: %s", exc)
            return {"error": str(exc)}

        yield_to_hub = make_yield_to_hub(self.context.web_runtime)

        prefix = "[DRY RUN] " if parsed['dry_run'] else ""
        log.info(
            "%sStarting backfill_legacy_trace_steps (project_ids=%s, cutoff_days=%s, dry_run=%s, batch_size=%s)",
            prefix, parsed['project_id_spec'], parsed['cutoff_days'], parsed['dry_run'], parsed['batch_size'],
        )
        start_ts = time.time()

        try:
            project_ids = resolve_target_project_ids(parsed['project_id_spec'])
        except ValueError as exc:
            log.error("backfill_legacy_trace_steps: project resolution failed: %s", exc)
            return {"error": str(exc)}

        by_project = {}
        totals = {}
        for project_id in project_ids:
            yield_to_hub()
            try:
                with db.with_project_schema_session(project_id) as session:
                    counters = backfill_project(
                        session, project_id, parsed['cutoff_days'], parsed['dry_run'], yield_to_hub,
                        batch_size=parsed['batch_size'],
                    )
            except Exception:  # pylint: disable=W0703
                log.exception("backfill_legacy_trace_steps: error in project %s", project_id)
                continue

            by_project[project_id] = counters
            for key, value in counters.items():
                totals[key] = totals.get(key, 0) + value
            log.info("%sbackfill_legacy_trace_steps: project %s — %s", prefix, project_id, counters)

        duration = round(time.time() - start_ts, 2)
        log.info(
            "%sExiting backfill_legacy_trace_steps — projects=%s totals=%s (duration=%ss)",
            prefix, len(project_ids), totals, duration,
        )
        return {
            "dry_run": parsed['dry_run'],
            "cutoff_days": parsed['cutoff_days'],
            "totals": totals,
            "by_project": by_project,
        }

    @web.method()
    def migrate_legacy_pipeline_webhooks(self, *args, **kwargs):
        """Admin task: move legacy pipeline webhook triggers to webhook rows, one way (#7402).

        A dry run by default: only dry_run=false writes. Idempotent: a migrated version is skipped.
        A version that cannot move keeps its legacy trigger and is logged; a failing project is reported.

        Param format:
            "project_id=<all|N>[;dry_run=false]"
        """
        # Imported here: the module needs the running plugin (database, vault, auth RPC)
        from ..utils.legacy_webhook_migration import migrate_project, parse_task_params

        try:
            spec, dry_run = parse_task_params(kwargs.get("param", "") or "")
            project_ids = resolve_target_project_ids(spec)
        except ValueError as exc:
            log.error("migrate_legacy_pipeline_webhooks: %s", exc)
            return {"error": str(exc)}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("%sStarting migrate_legacy_pipeline_webhooks (projects=%s)", prefix, len(project_ids))
        report = {"dry_run": dry_run, "projects": [], "errors": []}
        for project_id in project_ids:
            try:
                project = migrate_project(project_id, dry_run)
            except Exception as exc:  # noqa: BLE001 - one failing project must not stop the others
                log.exception("migrate_legacy_pipeline_webhooks: error in project %s", project_id)
                report["errors"].append({"project_id": project_id, "error": type(exc).__name__})
                continue
            if project["found"]:
                report["projects"].append(project)
        counts = [
            (p["project_id"], p["found"], len(p["migrated"]), len(p["skipped"]), len(p["failed"]))
            for p in report["projects"]
        ]
        log.info(
            "%sExiting migrate_legacy_pipeline_webhooks — (project, found, migrated, skipped, failed)=%s "
            "failed_projects=%s",
            prefix, counts, len(report["errors"]),
        )
        return report

    @web.method()
    def migrate_conversation_source_to_elitea(self, *args, **kwargs):
        """Admin task: rename legacy conversation source values to 'elitea'.

        Conversations created before the rebranding may have source='alita'.
        This migration updates them to 'elitea'.

        Idempotent: safe to run multiple times — only updates rows where source='alita'.

        Param format (optional):
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - dry run across all projects
            "project_id=all"          - migrate all projects
            "project_id=3"            - migrate project 3 only
        """
        from tools import db
        from ..models.conversation import Conversation

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_conversation_source_to_elitea: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error("migrate_conversation_source_to_elitea: project_id= is required. Format: project_id=<all|N>[;dry_run]")
            return {"migrated": 0, "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]"}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("Starting migrate_conversation_source_to_elitea (dry_run=%s, project_id_filter=%s)", dry_run, project_id_filter)
        start_ts = time.time()
        total_migrated = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:
            log.exception("migrate_conversation_source_to_elitea: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']
            try:
                with db.with_project_schema_session(project_id) as session:
                    count = session.query(Conversation).filter(
                        Conversation.source == 'alita'
                    ).count()

                    if count > 0:
                        log.info(
                            "%sproject %s: %d conversation(s) with source='alita'",
                            prefix, project_id, count
                        )
                        if not dry_run:
                            session.query(Conversation).filter(
                                Conversation.source == 'alita'
                            ).update({'source': 'elitea'}, synchronize_session=False)
                            session.commit()
                        total_migrated += count

            except Exception:
                log.exception(
                    "%smigrate_conversation_source_to_elitea: error in project %s", prefix, project_id
                )

        end_ts = time.time()
        log.info(
            "%sExiting migrate_conversation_source_to_elitea — %s %s conversation(s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated", total_migrated, round(end_ts - start_ts, 2)
        )
        return {"migrated": total_migrated, "dry_run": dry_run}

    @web.method()
    def migrate_admin_shell_to_inplace(self, *args, **kwargs):
        """Admin task (Bug #4643): merge legacy admin-publish "shell" applications
        back into their original applications.

        Background:
            Before the in-place admin publish flow was introduced, publishing
            an agent from inside the public project created a separate "shell"
            Application (shared_id=original.id) that hosted the published
            version.  This produced duplicate cards in the Admin agent listing.

        What this task does (per shell):
            1. Reassigns each ``published`` version's ``application_id`` from
               the shell to the original application.  Version IDs are
               preserved, so all references (sub-agent meta, AlitaTool
               settings, EntityToolMapping, conversation participants by
               version_id) keep working without changes.
            2. Updates ``version.meta.source_application_id`` to the original
               application id (was the shell id).
            3. Repoints embedded sub-agent ``meta.parent_published_app_id``
               from the shell to the original app id.
               (``parent_published_version_id`` stays unchanged.)
            4. Repoints ``Participant.entity_meta`` JSONB rows **across all
               project schemas** that reference the shell ``application_id`` to
               the original app id, so existing conversations in every project
               keep their proper agent identity.
            5. Merges ``application.meta.adoption`` from the shell into the
               original (sum ``conversation_count``, union ``project_ids``,
               recompute ``project_count``).
            6. Deletes the shell application (cascades base version).

        Version name collision handling:
            If a published version's name already exists on the original app,
            the migrating version is auto-renamed by appending
            ``_migrated_<unix_ts>`` to avoid the UniqueConstraint.

        Idempotent: re-running on already-migrated data finds zero shells
        matching the detection criteria.  Safe to run multiple times.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - dry run across all projects
            "project_id=all"          - migrate all projects
            "project_id=3"            - migrate project 3 only
        """
        from copy import deepcopy  # pylint: disable=C0415
        from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415
        from ..models.all import Application, ApplicationVersion  # pylint: disable=C0415
        from ..models.participants import Participant  # pylint: disable=C0415
        from ..models.enums.all import PublishStatus, ParticipantTypes  # pylint: disable=C0415
        from ..utils.utils import get_public_project_id  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error(
                            "migrate_admin_shell_to_inplace: invalid project_id '%s'", value
                        )
                        return {
                            "migrated": 0,
                            "error": f"invalid project_id: '{value}'",
                        }
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error(
                "migrate_admin_shell_to_inplace: project_id= is required. "
                "Format: project_id=<all|N>[;dry_run]"
            )
            return {
                "migrated": 0,
                "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]",
            }

        prefix = "[DRY RUN] " if dry_run else ""
        public_project_id = get_public_project_id()
        log.info(
            "%sStarting migrate_admin_shell_to_inplace "
            "(dry_run=%s, project_id_filter=%s, public_project_id=%s)",
            prefix, dry_run, project_id_filter, public_project_id,
        )
        start_ts = time.time()

        # Admin shells live ONLY in the public project.
        if project_id_filter is not None and project_id_filter != public_project_id:
            log.info(
                "migrate_admin_shell_to_inplace: project_id_filter=%s != public_project_id=%s, "
                "nothing to migrate",
                project_id_filter, public_project_id,
            )
            return {"migrated": 0, "skipped": 0, "dry_run": dry_run}

        migrated_shells = 0
        skipped_shells = 0
        migrated_versions = 0

        try:
            with db.with_project_schema_session(public_project_id) as session:
                # Detect admin shells: same-project owner+shared, shared_id set
                shells = session.query(Application).filter(
                    Application.owner_id == public_project_id,
                    Application.shared_owner_id == public_project_id,
                    Application.shared_id.isnot(None),
                ).all()

                log.info(
                    "%sFound %d admin shell application(s) in public project %s",
                    prefix, len(shells), public_project_id,
                )

                for shell in shells:
                    shell_id = shell.id
                    original_id = shell.shared_id
                    shell_name = shell.name

                    # Original may have been deleted manually — guard
                    original = session.query(Application).get(original_id)
                    if original is None:
                        log.warning(
                            "%sshell id=%s (%s): original app %s not found, skipping",
                            prefix, shell_id, shell_name, original_id,
                        )
                        skipped_shells += 1
                        continue

                    # Find published versions on the shell
                    pub_versions = session.query(ApplicationVersion).filter(
                        ApplicationVersion.application_id == shell_id,
                        ApplicationVersion.status == PublishStatus.published,
                    ).all()

                    if not pub_versions:
                        log.info(
                            "%sshell id=%s (%s): no published versions, deleting empty shell",
                            prefix, shell_id, shell_name,
                        )
                        if not dry_run:
                            session.delete(shell)
                            session.flush()
                        migrated_shells += 1
                        continue

                    # Collision check: auto-rename colliding version names
                    VERSION_NAME_MAX = ApplicationVersion.__table__.c.name.type.length
                    original_names = {
                        v.name for v in session.query(ApplicationVersion).filter(
                            ApplicationVersion.application_id == original_id,
                        ).all()
                    }
                    ts_suffix = f"_migrated_{int(start_ts)}"
                    rename_failed = False
                    for v in pub_versions:
                        if v.name in original_names:
                            new_name = f"{v.name}{ts_suffix}"
                            if len(new_name) > VERSION_NAME_MAX:
                                log.warning(
                                    "%sshell id=%s ver id=%s: SKIP — renamed '%s' "
                                    "would be %d chars (max %d)",
                                    prefix, shell_id, v.id, v.name,
                                    len(new_name), VERSION_NAME_MAX,
                                )
                                rename_failed = True
                                break
                            if new_name in original_names:
                                log.warning(
                                    "%sshell id=%s ver id=%s: SKIP — renamed '%s' "
                                    "also collides on original app id=%s",
                                    prefix, shell_id, v.id, new_name, original_id,
                                )
                                rename_failed = True
                                break
                            log.info(
                                "%sshell id=%s ver id=%s: rename '%s' -> '%s' "
                                "(collision with original app id=%s)",
                                prefix, shell_id, v.id, v.name, new_name, original_id,
                            )
                            if not dry_run:
                                v.name = new_name
                    if rename_failed:
                        skipped_shells += 1
                        continue

                    # 1+2. Reassign FK + fix source meta
                    for v in pub_versions:
                        log.info(
                            "%sshell id=%s ver id=%s '%s': reassign application_id %s -> %s",
                            prefix, shell_id, v.id, v.name, shell_id, original_id,
                        )
                        if not dry_run:
                            v.application_id = original_id
                            new_meta = deepcopy(v.meta or {})
                            new_meta['source_application_id'] = original_id
                            v.meta = new_meta
                            flag_modified(v, 'meta')
                        migrated_versions += 1

                    # 3. Repoint embedded sub-agents (parent_published_app_id)
                    embedded_versions = session.query(ApplicationVersion).filter(
                        ApplicationVersion.status == PublishStatus.embedded,
                        ApplicationVersion.meta['parent_published_app_id'].astext
                        == str(shell_id),
                    ).all()
                    for ev in embedded_versions:
                        log.info(
                            "%sshell id=%s: embedded sub-agent ver id=%s parent_app %s -> %s",
                            prefix, shell_id, ev.id, shell_id, original_id,
                        )
                        if not dry_run:
                            new_meta = deepcopy(ev.meta or {})
                            new_meta['parent_published_app_id'] = original_id
                            ev.meta = new_meta
                            flag_modified(ev, 'meta')

                    # 4. Repoint Participant.entity_meta across ALL projects
                    try:
                        all_projects = self.context.rpc_manager.call.project_list() or []
                    except Exception:  # pylint: disable=W0703
                        log.exception(
                            "%sshell id=%s: failed to list projects for participant fix",
                            prefix, shell_id,
                        )
                        all_projects = []

                    for proj in all_projects:
                        pid = proj['id']
                        try:
                            with db.with_project_schema_session(pid) as p_session:
                                participants = p_session.query(Participant).filter(
                                    Participant.entity_name == ParticipantTypes.application,
                                    Participant.entity_meta['id'].astext == str(shell_id),
                                ).all()
                                for p in participants:
                                    log.info(
                                        "%sshell id=%s: project %s participant id=%s "
                                        "entity_meta.id %s -> %s",
                                        prefix, shell_id, pid, p.id, shell_id, original_id,
                                    )
                                    if not dry_run:
                                        new_em = deepcopy(p.entity_meta or {})
                                        new_em['id'] = original_id
                                        p.entity_meta = new_em
                                        flag_modified(p, 'entity_meta')
                                if not dry_run:
                                    p_session.commit()
                        except Exception:  # pylint: disable=W0703
                            log.exception(
                                "%sshell id=%s: error fixing participants in project %s",
                                prefix, shell_id, pid,
                            )

                    # 5. Merge adoption counter
                    shell_adoption = (shell.meta or {}).get('adoption') or {}
                    if shell_adoption:
                        orig_meta = deepcopy(original.meta or {})
                        orig_adoption = orig_meta.get('adoption') or {
                            'conversation_count': 0,
                            'project_count': 0,
                            'project_ids': [],
                        }
                        merged_ids = list({
                            *(orig_adoption.get('project_ids') or []),
                            *(shell_adoption.get('project_ids') or []),
                        })
                        merged = {
                            'conversation_count': int(orig_adoption.get('conversation_count', 0))
                            + int(shell_adoption.get('conversation_count', 0)),
                            'project_count': len(merged_ids),
                            'project_ids': merged_ids,
                        }
                        log.info(
                            "%sshell id=%s: merge adoption %s + %s = %s into original id=%s",
                            prefix, shell_id, orig_adoption, shell_adoption, merged, original_id,
                        )
                        if not dry_run:
                            orig_meta['adoption'] = merged
                            original.meta = orig_meta
                            flag_modified(original, 'meta')

                    # 6. Delete the shell (cascades base version row)
                    log.info(
                        "%sshell id=%s (%s): deleting shell application",
                        prefix, shell_id, shell_name,
                    )
                    if not dry_run:
                        session.delete(shell)
                        session.flush()

                    migrated_shells += 1

                if not dry_run:
                    session.commit()

        except Exception:  # pylint: disable=W0703
            log.exception(
                "%smigrate_admin_shell_to_inplace: error in public project %s",
                prefix, public_project_id,
            )

        end_ts = time.time()
        log.info(
            "%sExiting migrate_admin_shell_to_inplace — "
            "%s %s shell(s), %s version(s); skipped %s shell(s) (duration = %ss)",
            prefix,
            "would migrate" if dry_run else "migrated",
            migrated_shells,
            migrated_versions,
            skipped_shells,
            round(end_ts - start_ts, 2),
        )
        return {
            "migrated_shells": migrated_shells,
            "migrated_versions": migrated_versions,
            "skipped_shells": skipped_shells,
            "dry_run": dry_run,
        }

    @web.method()
    def migrate_ado_project_to_toolkit(self, *args, **kwargs):
        """Admin task: migrate 'project' from ADO configuration to toolkit settings.

        Migration #3620: Move ADO project from configuration (credentials) to toolkit level.

        This migration:
        1. Finds ADO toolkits (ado_boards, ado_repos, ado_wiki, ado_plans)
        2. For each toolkit without 'project' in settings:
           - Looks up the referenced ADO configuration by elitea_title
           - Copies 'project' from configuration.data to toolkit.settings
        3. After ALL toolkits are updated, removes 'project' from ADO configurations

        Transactional: if any toolkit fails to update, the entire project rolls back
        and configurations are not modified (prevents data loss).

        Idempotent: safe to run multiple times — skips toolkits that already have 'project'.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - dry run across all projects
            "project_id=all"          - migrate all projects
            "project_id=3"            - migrate project 3 only

        Always run with dry_run first to verify expected changes.
        """
        from tools import db  # pylint: disable=C0415
        from ..models.all import EliteATool  # pylint: disable=C0415

        # Import Configuration model
        try:
            from plugins.configurations.models.configuration import Configuration  # pylint: disable=C0415
        except ImportError:
            log.error("migrate_ado_project_to_toolkit: configurations plugin not available")
            return {"migrated": 0, "error": "configurations plugin not available"}

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_ado_project_to_toolkit: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error("migrate_ado_project_to_toolkit: project_id= is required. Format: project_id=<all|N>[;dry_run]")
            return {"migrated": 0, "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]"}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("Starting migrate_ado_project_to_toolkit (dry_run=%s, project_id_filter=%s)", dry_run, project_id_filter)
        start_ts = time.time()

        # Track migration results
        total_results = {
            "toolkits_migrated": 0,
            "toolkits_skipped": 0,
            "configurations_cleaned": 0,
            "failed_projects": 0,
            "errors": []
        }

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_ado_project_to_toolkit: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']

            try:
                results = _run_ado_project_migration(
                    project_id, dry_run, prefix,
                    db, EliteATool, Configuration,
                )
                total_results["toolkits_migrated"] += results["toolkits_migrated"]
                total_results["toolkits_skipped"] += results["toolkits_skipped"]
                total_results["configurations_cleaned"] += results["configurations_cleaned"]
                total_results["errors"].extend(results.get("errors", []))

            except Exception as e:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_ado_project_to_toolkit: error in project %s", prefix, project_id
                )
                total_results["failed_projects"] += 1
                total_results["errors"].append({
                    "project_id": project_id,
                    "error": str(e)
                })

        end_ts = time.time()
        log.info(
            "%sExiting migrate_ado_project_to_toolkit — %s %s toolkit(s), cleaned %s config(s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated",
            total_results["toolkits_migrated"], total_results["configurations_cleaned"],
            round(end_ts - start_ts, 2)
        )

        return {
            "toolkits_migrated": total_results["toolkits_migrated"],
            "toolkits_skipped": total_results["toolkits_skipped"],
            "configurations_cleaned": total_results["configurations_cleaned"],
            "failed_projects": total_results["failed_projects"],
            "errors": total_results["errors"],
            "dry_run": dry_run
        }

    @web.method()
    def migrate_agent_version_null_instructions(self, *args, **kwargs):
        """Admin task: fix agent versions where instructions is NULL instead of empty string.

        Some agent versions have instructions=NULL which causes Pydantic validation errors
        when the field expects a string type. This migration updates NULL to empty string ''.

        Idempotent: safe to run multiple times — only updates rows where instructions IS NULL.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - dry run across all projects
            "project_id=all"          - migrate all projects
            "project_id=3"            - migrate project 3 only
        """
        from tools import db
        from ..models.all import ApplicationVersion

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None
        project_id_found = False

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                project_id_found = True
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_agent_version_null_instructions: invalid project_id '%s'", value)
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        if not project_id_found:
            log.error("migrate_agent_version_null_instructions: project_id= is required. Format: project_id=<all|N>[;dry_run]")
            return {"migrated": 0, "error": "project_id= is required. Format: project_id=<all|N>[;dry_run]"}

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("Starting migrate_agent_version_null_instructions (dry_run=%s, project_id_filter=%s)", dry_run, project_id_filter)
        start_ts = time.time()
        total_migrated = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:
            log.exception("migrate_agent_version_null_instructions: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project['id']
            try:
                with db.with_project_schema_session(project_id) as session:
                    count = session.query(ApplicationVersion).filter(
                        ApplicationVersion.instructions.is_(None)
                    ).count()

                    if count > 0:
                        log.info(
                            "%sproject %s: %d agent version(s) with instructions=NULL",
                            prefix, project_id, count
                        )
                        if not dry_run:
                            session.query(ApplicationVersion).filter(
                                ApplicationVersion.instructions.is_(None)
                            ).update({'instructions': ''}, synchronize_session=False)
                            session.commit()
                        total_migrated += count

            except Exception:
                log.exception(
                    "%smigrate_agent_version_null_instructions: error in project %s", prefix, project_id
                )

        end_ts = time.time()
        log.info(
            "%sExiting migrate_agent_version_null_instructions — %s %s version(s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated", total_migrated, round(end_ts - start_ts, 2)
        )
        return {"migrated": total_migrated, "dry_run": dry_run}

    @web.method()
    def backfill_published_fork_metadata(self, *args, **kwargs):
        """Admin task: give legacy published versions the description of their nested pipelines and agents (#7788).

        A version published before #7788 holds, for the pipelines and agents nested in it, no description, so a fork
        of it creates them empty. The description is read back from the original entity that the version names in its
        meta. Only a missing value that the original still has is copied: nothing is overwritten or blanked, so a
        second run changes nothing. An original that was deleted (its project, its version, or a nested agent or
        pipeline) is skipped and reported; the version is then left as published, or filled as far as the rest of the
        original can be read.

        The values come from the original AS IT IS TODAY, not as it was published: a description edited since
        publishing is copied as edited, and was not reviewed.

        Editor notes are author-only and are never copied into a published version.

        Only a legacy version is touched (see ``_is_legacy_published_version``). One published after the fix keeps
        what it was published with.

        One request does the whole run unless ``limit`` is given; with it, a run does at most that many versions and
        returns ``next_after_id``, to pass as ``after_id`` to continue (None means the run reached the end).

        Param format (optional):
            "[dry_run=false][;limit=<N>][;after_id=<N>]"

        Examples:
            ""                                   - dry run (default; changes nothing)
            "dry_run=false"                      - fill the nested descriptions of the legacy versions
            "dry_run=false;limit=200"            - the same, 200 versions at a time
            "dry_run=false;limit=200;after_id=X" - the next 200, X being next_after_id of the run before
        """
        from ..utils.admin_task_params import dry_run_flag  # pylint: disable=C0415

        usage = "[dry_run=false][;limit=<N>][;after_id=<N>]"
        param = kwargs.get("param", "") or ""
        limit, after_id = None, 0
        for segment in param.split(";"):
            key, sep, value = segment.strip().partition("=")
            key, value = key.strip().lower(), value.strip()
            if key not in ("limit", "after_id") or not sep:
                continue
            try:
                number = int(value)
                if number < (1 if key == "limit" else 0):
                    raise ValueError(value)
            except ValueError:
                log.error("backfill_published_fork_metadata: invalid %s '%s'", key, value)
                return {"error": f"invalid {key}: '{value}'. Format: {usage}"}
            if key == "limit":
                limit = number
            else:
                after_id = number
        try:
            public_project_id = get_public_project_id()
        except Exception:  # pylint: disable=W0703
            log.exception("backfill_published_fork_metadata: no public project")
            return {"error": "public project not found"}

        dry_run = dry_run_flag(param)
        log.info("backfill_published_fork_metadata: public project %s, dry_run=%s, limit=%s, after_id=%s",
                 public_project_id, dry_run, limit, after_id)
        result = _run_published_fork_backfill(public_project_id, dry_run, limit, after_id)
        log.info("backfill_published_fork_metadata: %s", {k: v for k, v in result.items() if k != "rows"})
        return result

    # pylint: disable=R,W0613
    @web.method()
    def migrate_sharepoint_site_url_to_toolkit(self, *args, **kwargs):
        """Admin task: copy 'site_url' from the SharePoint credential to its toolkits (#7197).

        The Site URL now belongs to the SharePoint toolkit, so one credential can serve many sites. For every
        SharePoint toolkit without its own 'site_url' this copies the value from the credential it references.
        The credential keeps its (now hidden, deprecated) 'site_url' on purpose: other toolkits, private
        credentials and toolkits not migrated yet fall back to it at run time, so nothing stops working.

        Idempotent: toolkits that already have a 'site_url' are skipped. Toolkits whose credential cannot be found
        in the same project (private or shared credentials) are skipped and counted; they keep using the fallback.

        Param format:
            "project_id=<all|N>[;dry_run]"
        """
        from tools import db  # pylint: disable=C0415
        from ..models.all import EliteATool  # pylint: disable=C0415

        try:
            from plugins.configurations.models.configuration import Configuration  # pylint: disable=C0415
        except ImportError:
            log.error("migrate_sharepoint_site_url_to_toolkit: configurations plugin not available")
            return {"migrated": 0, "error": "configurations plugin not available"}

        usage = "project_id=<all|N>[;dry_run]"
        values, error = _parse_project_param(
            "migrate_sharepoint_site_url_to_toolkit", kwargs.get("param", "") or "", usage)
        if error:
            return {"migrated": 0, "error": error}
        dry_run = values["dry_run"]
        prefix = "[DRY RUN] " if dry_run else ""

        try:
            project_ids = _target_project_ids(self.context.rpc_manager, kwargs.get("param", "") or "")
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_sharepoint_site_url_to_toolkit: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        total = {"toolkits_migrated": 0, "toolkits_skipped": 0, "failed_projects": 0, "errors": []}
        for project_id in project_ids:
            try:
                result = _run_sharepoint_site_url_migration(
                    project_id, dry_run, prefix, db, EliteATool, Configuration)
                total["toolkits_migrated"] += result["toolkits_migrated"]
                total["toolkits_skipped"] += result["toolkits_skipped"]
            except Exception as e:  # pylint: disable=W0703
                log.exception("%smigrate_sharepoint_site_url_to_toolkit: error in project %s", prefix, project_id)
                total["failed_projects"] += 1
                total["errors"].append({"project_id": project_id, "error": str(e)})
        total["dry_run"] = dry_run
        return total

    @web.method()
    def migrate_llm_model(self, *args, **kwargs):
        """Migrate stale LLM model_name references in ApplicationVersions and ParticipantMappings.

        LLM section only. Idempotent — safe to re-run after interruption.
        Dry-run is OFF by default — pass dry_run=true to preview changes without mutating.

        Params (semicolon-separated):
            from=<deprecated_model_name>  (required)
            to=<new_model_name>           (required, must exist as shared LLM in public project)
            project_id=<int|X-Y|all>      (optional, default: all)
            dry_run=<true|false>           (optional, default: false)

        Examples:
            from=gpt-4;to=gpt-4o                   - live run (all projects)
            from=gpt-4;to=gpt-4o;dry_run=true      - dry run to preview changes
            from=claude-2;to=claude-3-5-sonnet;project_id=1-1000;dry_run=true  - dry run on projects 1-1000
            from=o1-preview;to=gpt-4o;project_id=42  - live run on project 42 only
        """
        from tools import db  # pylint: disable=C0415

        start_ts = time.time()

        # ── 1. Parse and validate params ──────────────────────────────────
        raw_param = kwargs.get("param", "")
        try:
            params = parse_migration_params(raw_param)
        except ValueError as exc:
            log.error("Invalid params: %s", exc)
            return

        from_model = params['from_model']
        to_model = params['to_model']
        dry_run = params['dry_run']

        log.info(
            "Params: from=%s  to=%s  project_id=%s  dry_run=%s",
            from_model, to_model, params['project_id_spec'], dry_run,
        )

        # ── 2. Pre-flight: validate target model exists ───────────────────
        try:
            target_config = validate_target_model(to_model)
        except ValueError as exc:
            log.error("Pre-flight failed: %s", exc)
            return

        target_supports_reasoning = bool(target_config.get('supports_reasoning', False))
        public_project_id = get_public_project_id()

        # ── 3. Look up source model capabilities (best-effort) ────────────
        source_supports_reasoning = lookup_source_model_capabilities(from_model)
        if source_supports_reasoning is None:
            log.info(
                "Source model %s not found in available models (likely deleted). "
                "Cross-family defaults will be applied.",
                from_model,
            )
        else:
            log.info(
                "Source model %s: supports_reasoning=%s",
                from_model, source_supports_reasoning,
            )

        # ── 4. Build settings factory closure ─────────────────────────────
        settings_factory = partial(
            build_new_llm_settings,
            new_model_name=to_model,
            new_model_project_id=public_project_id,
            target_supports_reasoning=target_supports_reasoning,
            source_supports_reasoning=source_supports_reasoning,
        )

        # ── 5. Resolve target projects ────────────────────────────────────
        try:
            project_ids = resolve_target_project_ids(params['project_id_spec'])
        except ValueError as exc:
            log.error("Project resolution failed: %s", exc)
            return

        # ── 6. Per-project migration ──────────────────────────────────────
        total_projects = len(project_ids)
        total_versions = 0
        total_mappings = 0
        projects_touched = 0

        for idx, project_id in enumerate(project_ids, 1):
            try:
                with db.get_session(project_id) as session:
                    v_count = migrate_application_versions(
                        session, from_model, settings_factory, dry_run,
                    )
                    m_count = migrate_participant_mappings(
                        session, from_model, settings_factory, dry_run,
                    )

                    if v_count or m_count:
                        if not dry_run:
                            session.commit()
                        projects_touched += 1
                        total_versions += v_count
                        total_mappings += m_count
                        log.info(
                            "Project %s (%s/%s): %s versions, %s mappings %s",
                            project_id, idx, total_projects,
                            v_count, m_count,
                            "[dry_run]" if dry_run else "[committed]",
                        )
            except Exception:  # pylint: disable=W0702
                log.exception("Error processing project %s, skipping", project_id)

        # ── 7. Summary ───────────────────────────────────────────────────
        duration = time.time() - start_ts
        log.info(
            "Done%s. Projects scanned: %s, touched: %s. "
            "ApplicationVersions: %s, ParticipantMappings: %s. Duration: %.1fs",
            " [DRY RUN]" if dry_run else "",
            total_projects, projects_touched,
            total_versions, total_mappings,
            duration,
        )

    # pylint: disable=R,W0613
    @web.method()
    def heal_llm_settings_family_conflicts(self, *args, **kwargs):
        """Heal-all normalizer for family-misaligned llm_settings across ApplicationVersion and
        ParticipantMapping rows (issues #5821 + #5858). Does NOT change model_name/model_project_id,
        only aligns temperature/reasoning_effort against each row's own model's real
        supports_reasoning. Idempotent -- safe to re-run.

        Arms (all judged per-row against the resolved model's real supports_reasoning, looked up
        per project via RPC):
          - reasoning model + temperature + active effort  -> strip temperature (#5821)
          - non-reasoning model + active effort            -> strip effort (impossible config)
          - reasoning model + null effort                  -> set effort (#5858)

        A bare null effort on a reasoning model is the unset/stale default and IS a defect (same
        shape #5859 rejects at write time). An explicit reasoning_effort='none' is the deliberate
        thinking-off escape hatch and is never touched.

        Dry-run is ON by default (unlike migrate_llm_model) since this task has no from/to
        model boundary and scans every project. Pass dry_run=false to apply changes.

        Params (semicolon-separated):
            project_id=<int|X-Y|all>      (optional, default: all)
            dry_run=<true|false>           (optional, default: true)

        Examples:
            (no params)                          - dry run across all projects
            dry_run=false                        - live run across all projects
            project_id=42;dry_run=false           - live run on project 42 only
            project_id=1-1000;dry_run=true        - dry run on projects 1-1000
        """
        from tools import db  # pylint: disable=C0415

        start_ts = time.time()

        raw_param = kwargs.get("param", "")
        try:
            params = parse_heal_params(raw_param)
        except ValueError as exc:
            log.error("Invalid params: %s", exc)
            return

        dry_run = params['dry_run']
        log.info("Params: project_id=%s  dry_run=%s", params['project_id_spec'], dry_run)

        try:
            project_ids = resolve_target_project_ids(params['project_id_spec'])
        except ValueError as exc:
            log.error("Project resolution failed: %s", exc)
            return

        total_projects = len(project_ids)
        total_versions = 0
        total_mappings = 0
        projects_touched = 0

        for idx, project_id in enumerate(project_ids, 1):
            try:
                with db.get_session(project_id) as session:
                    v_count = heal_family_conflict_versions(session, project_id, dry_run)
                    m_count = heal_family_conflict_mappings(session, project_id, dry_run)

                    if v_count or m_count:
                        if not dry_run:
                            session.commit()
                        projects_touched += 1
                        total_versions += v_count
                        total_mappings += m_count
                        log.info(
                            "Project %s (%s/%s): %s versions, %s mappings %s",
                            project_id, idx, total_projects,
                            v_count, m_count,
                            "[dry_run]" if dry_run else "[committed]",
                        )
            except Exception:  # pylint: disable=W0702
                log.exception("Error processing project %s, skipping", project_id)

        duration = time.time() - start_ts
        log.info(
            "Done%s. Projects scanned: %s, touched: %s. "
            "ApplicationVersions: %s, ParticipantMappings: %s. Duration: %.1fs",
            " [DRY RUN]" if dry_run else "",
            total_projects, projects_touched,
            total_versions, total_mappings,
            duration,
        )

    # pylint: disable=R,W0613
    @web.method()
    def migrate_embedding_model(self, *args, **kwargs):
        """Migrate stale embedding model references in toolkit settings.

        Embedding section only. Embedding model names are stored as plain
        strings in EliteATool.settings under the ``embedding_model`` and
        ``toolkit_configuration_embedding_model`` fields; this task swaps a
        deprecated name for a new one. Idempotent -- safe to re-run.

        NOTE: changing the embedding model may require RE-INDEXING affected
        datasources, as vectors produced by different models are not
        interchangeable. Re-indexing is NOT performed by this task.

        Dry-run is OFF by default -- pass dry_run=true to preview changes.

        Params (semicolon-separated):
            from=<deprecated_model_name>  (required)
            to=<new_model_name>           (required, must exist as shared embedding in public project)
            project_id=<int|X-Y|all>      (optional, default: all)
            dry_run=<true|false>           (optional, default: false)

        Examples:
            from=text-embedding-ada-002;to=text-embedding-3-small                  - live run (all projects)
            from=text-embedding-ada-002;to=text-embedding-3-small;dry_run=true     - dry run to preview changes
            from=text-embedding-ada-002;to=text-embedding-3-small;project_id=42     - live run on project 42 only
        """
        from tools import db  # pylint: disable=C0415

        start_ts = time.time()

        # ── 1. Parse and validate params ──────────────────────────────────
        raw_param = kwargs.get("param", "")
        try:
            params = parse_migration_params(raw_param)
        except ValueError as exc:
            log.error("Invalid params: %s", exc)
            return

        from_model = params['from_model']
        to_model = params['to_model']
        dry_run = params['dry_run']

        log.info(
            "Params: from=%s  to=%s  project_id=%s  dry_run=%s",
            from_model, to_model, params['project_id_spec'], dry_run,
        )

        # ── 2. Pre-flight: validate target model exists ───────────────────
        try:
            validate_target_embedding_model(to_model)
        except ValueError as exc:
            log.error("Pre-flight failed: %s", exc)
            return

        # ── 3. Resolve target projects ────────────────────────────────────
        try:
            project_ids = resolve_target_project_ids(params['project_id_spec'])
        except ValueError as exc:
            log.error("Project resolution failed: %s", exc)
            return

        # ── 4. Per-project migration ──────────────────────────────────────
        total_projects = len(project_ids)
        total_toolkits = 0
        projects_touched = 0

        for idx, project_id in enumerate(project_ids, 1):
            try:
                with db.get_session(project_id) as session:
                    t_count = migrate_toolkit_embedding_models(
                        session, from_model, to_model, dry_run,
                    )

                    if t_count:
                        if not dry_run:
                            session.commit()
                        projects_touched += 1
                        total_toolkits += t_count
                        log.info(
                            "Project %s (%s/%s): %s toolkits %s",
                            project_id, idx, total_projects, t_count,
                            "[dry_run]" if dry_run else "[committed]",
                        )
            except Exception:  # pylint: disable=W0702
                log.exception("Error processing project %s, skipping", project_id)

        # ── 5. Summary ────────────────────────────────────────────────────
        duration = time.time() - start_ts
        log.info(
            "Done%s. Projects scanned: %s, touched: %s. Toolkits: %s. Duration: %.1fs",
            " [DRY RUN]" if dry_run else "",
            total_projects, projects_touched, total_toolkits, duration,
        )

    @web.method("collections_removal_migration")
    def collections_removal_migration(self, *args, **kwargs):
        """Drop prompt_collections table and applications.collections column for all or specific projects.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all"          - migrate all projects
            "project_id=all;dry_run"  - dry run across all projects (no DB writes)
            "project_id=34"           - migrate project 34 only
            "project_id=34;dry_run"   - dry run for project 34

        Always run with dry_run first to verify expected changes.
        """
        from plugins.admin.tasks.logs import make_logger
        from sqlalchemy import text
        from tools import db, serialize

        with make_logger() as log:
            param = kwargs.get("param", "") or ""
            dry_run = False
            project_id_filter = None

            for seg in [s.strip() for s in param.split(";")]:
                seg_lower = seg.lower()
                if seg_lower.startswith("project_id="):
                    value = seg[len("project_id="):].strip()
                    if value.lower() != "all":
                        try:
                            project_id_filter = int(value)
                        except ValueError:
                            log.warning(
                                "collections_removal_migration: invalid project_id '%s', scanning all",
                                value,
                            )
                elif seg_lower == "dry_run":
                    dry_run = True

            mode = "DRY RUN" if dry_run else "LIVE"
            log.info(
                "[collections_removal_migration] [%s] Starting. project_id=%s",
                mode, project_id_filter if project_id_filter is not None else "all",
            )

            try:
                if project_id_filter is not None:
                    projects = [{"id": project_id_filter}]
                else:
                    projects = self.context.rpc_manager.timeout(120).project_list() or []
            except Exception:  # pylint: disable=W0703
                log.exception("collections_removal_migration: failed to list projects")
                return serialize({"error": "failed to list projects"})

            results = []
            errors = []

            for project in projects:
                pid = project["id"]
                try:
                    with db.get_session(pid) as session:
                        has_collections_table = session.execute(text(
                            "SELECT EXISTS ("
                            "  SELECT 1 FROM information_schema.tables"
                            f"  WHERE table_schema = 'p_{pid}'"
                            "  AND table_name = 'prompt_collections'"
                            ")"
                        )).scalar()

                        has_collections_column = session.execute(text(
                            "SELECT EXISTS ("
                            "  SELECT 1 FROM information_schema.columns"
                            f"  WHERE table_schema = 'p_{pid}'"
                            "  AND table_name = 'applications'"
                            "  AND column_name = 'collections'"
                            ")"
                        )).scalar()

                        entry = {
                            "project_id": pid,
                            "prompt_collections_table_exists": has_collections_table,
                            "applications_collections_column_exists": has_collections_column,
                        }

                        if not dry_run:
                            if has_collections_table:
                                session.execute(text(
                                    f"DROP TABLE p_{pid}.prompt_collections"
                                ))
                            if has_collections_column:
                                session.execute(text(
                                    f"ALTER TABLE p_{pid}.applications DROP COLUMN collections"
                                ))
                            session.commit()
                            entry["status"] = "migrated"
                        else:
                            entry["status"] = "dry_run"

                    log.info("[collections_removal_migration] [%s] project_id=%s: %s", mode, pid, entry)
                    results.append(entry)

                except Exception as e:
                    log.error("[collections_removal_migration] [%s] project_id=%s failed: %s", mode, pid, e)
                    errors.append({"project_id": pid, "error": str(e)})

            log.info(
                "[collections_removal_migration] [%s] Finished: results=%s, errors=%s",
                mode, results, errors,
            )

            return serialize({
                "dry_run": dry_run,
                "results": results,
                "errors": errors,
            })

    @web.method("datasource_removal_migration")
    def datasource_removal_migration(self, *args, **kwargs):
        """Delete datasource participants and datasource-type tools for all or specific projects.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all"          - migrate all projects
            "project_id=all;dry_run"  - dry run across all projects (no DB writes)
            "project_id=34"           - migrate project 34 only
            "project_id=34;dry_run"   - dry run for project 34

        Always run with dry_run first to verify expected changes.
        """
        from plugins.admin.tasks.logs import make_logger
        from sqlalchemy import text
        from tools import db, serialize

        with make_logger() as log:
            param = kwargs.get("param", "") or ""
            dry_run = False
            project_id_filter = None

            for seg in [s.strip() for s in param.split(";")]:
                seg_lower = seg.lower()
                if seg_lower.startswith("project_id="):
                    value = seg[len("project_id="):].strip()
                    if value.lower() != "all":
                        try:
                            project_id_filter = int(value)
                        except ValueError:
                            log.warning(
                                "datasource_removal_migration: invalid project_id '%s', scanning all",
                                value,
                            )
                elif seg_lower == "dry_run":
                    dry_run = True

            mode = "DRY RUN" if dry_run else "LIVE"
            log.info(
                "[datasource_removal_migration] [%s] Starting. project_id=%s",
                mode, project_id_filter if project_id_filter is not None else "all",
            )

            try:
                if project_id_filter is not None:
                    projects = [{"id": project_id_filter}]
                else:
                    projects = self.context.rpc_manager.timeout(120).project_list() or []
            except Exception:  # pylint: disable=W0703
                log.exception("datasource_removal_migration: failed to list projects")
                return serialize({"error": "failed to list projects"})

            results = []
            errors = []

            for project in projects:
                pid = project["id"]
                try:
                    with db.get_session(pid) as session:
                        participants_count = session.execute(text(
                            f"SELECT COUNT(*) FROM p_{pid}.chat_participants"
                            " WHERE entity_name = 'datasource'"
                        )).scalar()

                        tools_count = session.execute(text(
                            f"SELECT COUNT(*) FROM p_{pid}.elitea_tools"
                            " WHERE type = 'datasource'"
                        )).scalar()

                        entry = {
                            "project_id": pid,
                            "participants_to_delete": participants_count,
                            "tools_to_delete": tools_count,
                        }

                        if not dry_run:
                            if participants_count:
                                session.execute(text(
                                    f"DELETE FROM p_{pid}.chat_participants"
                                    " WHERE entity_name = 'datasource'"
                                ))
                            if tools_count:
                                session.execute(text(
                                    f"DELETE FROM p_{pid}.elitea_tools"
                                    " WHERE type = 'datasource'"
                                ))
                            session.commit()
                            entry["status"] = "migrated"
                        else:
                            entry["status"] = "dry_run"

                    log.info("[datasource_removal_migration] [%s] project_id=%s: %s", mode, pid, entry)
                    results.append(entry)

                except Exception as e:
                    log.error("[datasource_removal_migration] [%s] project_id=%s failed: %s", mode, pid, e)
                    errors.append({"project_id": pid, "error": str(e)})

            log.info(
                "[datasource_removal_migration] [%s] Finished: results=%s, errors=%s",
                mode, results, errors,
            )

            return serialize({
                "dry_run": dry_run,
                "results": results,
                "errors": errors,
            })

    @web.method("migrate_budget_alert_columns")
    def migrate_budget_alert_columns(self, *args, **kwargs):  # pylint: disable=W0613
        """Admin task: add the budget-alert tracking columns to user_budgets.

        Budget notifications record the highest threshold already alerted for a period so a
        warning fires once. project_budgets has those columns already; user_budgets needs
        them for the per-member alerts.

        Shared-schema table, so there is no per-project loop. Idempotent
        (ADD COLUMN IF NOT EXISTS): safe to run more than once, no dry run needed.
        """
        from sqlalchemy import text  # pylint: disable=C0415

        statements = [
            f"ALTER TABLE {c.POSTGRES_SCHEMA}.user_budgets "
            "ADD COLUMN IF NOT EXISTS last_alerted_pct INTEGER",
            f"ALTER TABLE {c.POSTGRES_SCHEMA}.user_budgets "
            "ADD COLUMN IF NOT EXISTS last_alerted_period VARCHAR(8)",
        ]
        #
        applied = []
        #
        try:
            with db.get_session(None) as session:
                for statement in statements:
                    session.execute(text(statement))
                    applied.append(statement)
                session.commit()
        except Exception as exc:  # pylint: disable=W0703
            log.exception("migrate_budget_alert_columns: failed")
            return {"ok": False, "applied": len(applied), "error": str(exc)}
        #
        log.info("migrate_budget_alert_columns: applied %s statement(s)", len(applied))
        #
        return {"ok": True, "applied": len(applied)}

    @web.method("migrate_project_member_default_limit")
    def migrate_project_member_default_limit(self, *args, **kwargs):  # pylint: disable=W0613
        """Admin task: add the per-project member default limit column to project_budgets.

        Holds one limit that applies to every member of the project who has no limit of
        their own, between their row and the platform default.

        Shared-schema table, so there is no per-project loop. Idempotent
        (ADD COLUMN IF NOT EXISTS): safe to run more than once, no dry run needed.
        """
        from sqlalchemy import text  # pylint: disable=C0415

        statement = (
            f"ALTER TABLE {c.POSTGRES_SCHEMA}.project_budgets "
            "ADD COLUMN IF NOT EXISTS member_default_limit DOUBLE PRECISION"
        )
        #
        try:
            with db.get_session(None) as session:
                session.execute(text(statement))
                session.commit()
        except Exception as exc:  # pylint: disable=W0703
            log.exception("migrate_project_member_default_limit: failed")
            return {"ok": False, "applied": 0, "error": str(exc)}
        #
        log.info("migrate_project_member_default_limit: applied")
        #
        return {"ok": True, "applied": 1}

    @web.method()
    def migrate_empty_conversation_starters(self, *args, **kwargs):
        """Admin task: remove empty/null entries from conversation_starters in all agent versions.

        Iterates all projects and all application_versions, strips null/blank
        string entries from the JSON array, and writes back the cleaned list.
        Versions where conversation_starters is already clean are skipped.
        Idempotent: safe to run multiple times.

        Param format (optional):
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - preview across all projects
            "project_id=all"          - clean all projects
            "project_id=3"            - clean project 3 only
        """
        from tools import db  # pylint: disable=C0415
        from ..models.all import ApplicationVersion  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error(
                            "migrate_empty_conversation_starters: invalid project_id '%s'", value
                        )
                        return {"migrated": 0, "error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        prefix = "[DRY RUN] " if dry_run else ""
        log.info(
            "Starting migrate_empty_conversation_starters (dry_run=%s, project_id_filter=%s)",
            dry_run, project_id_filter
        )
        start_ts = time.time()
        total_versions = 0

        try:
            if project_id_filter is not None:
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list() or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_empty_conversation_starters: failed to list projects")
            return {"migrated": 0, "error": "failed to list projects"}

        for project in projects:
            project_id = project["id"]
            try:
                with db.with_project_schema_session(project_id) as session:
                    versions = session.query(ApplicationVersion).filter(
                        ApplicationVersion.conversation_starters.isnot(None)
                    ).all()

                    for version in versions:
                        starters = version.conversation_starters
                        if not isinstance(starters, list):
                            continue
                        cleaned = [s for s in starters if s is not None and str(s).strip()]
                        if len(cleaned) == len(starters):
                            continue
                        log.info(
                            "%sproject %s, version id=%s: %d -> %d starter(s)",
                            prefix, project_id, version.id, len(starters), len(cleaned)
                        )
                        if not dry_run:
                            version.conversation_starters = cleaned
                        total_versions += 1

                    if not dry_run:
                        session.commit()

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "migrate_empty_conversation_starters: error in project %s", project_id
                )

        end_ts = time.time()
        log.info(
            "%sExiting migrate_empty_conversation_starters — %s %s version(s) (duration = %ss)",
            prefix, "would migrate" if dry_run else "migrated",
            total_versions, round(end_ts - start_ts, 2)
        )
        return {"migrated": total_versions, "dry_run": dry_run}

    @web.method("migrate_share_token_columns")
    def migrate_share_token_columns(self, *args, **kwargs):  # pylint: disable=W0613
        """Admin task: add share-token columns to chat_conversation_share_tokens.

        Adds the following columns where missing (idempotent, ADD COLUMN IF NOT EXISTS):
          - message_group_ids  JSON      — partial-scope group allow-list (issue #1431)
          - failed_attempts    INTEGER   — rate-limit counter (issue #1431)
          - locked_until       TIMESTAMP — rate-limit lockout expiry (issue #1431)

        Iterates all per-project schemas. Safe to run multiple times.
        Registered under release group R-2.0.6.

        Param format (optional):
            "dry_run"

        Examples:
            ""         - run migration across all projects
            "dry_run"  - preview which projects need the columns (no DB writes)
        """
        from sqlalchemy import text  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415

        # Each entry: (column_name, DDL fragment for ALTER TABLE ADD COLUMN)
        COLUMNS = [
            ("message_group_ids", "ADD COLUMN IF NOT EXISTS message_group_ids JSON"),
            ("failed_attempts",   "ADD COLUMN IF NOT EXISTS failed_attempts INTEGER NOT NULL DEFAULT 0"),
            ("locked_until",      "ADD COLUMN IF NOT EXISTS locked_until TIMESTAMP"),
        ]

        param = kwargs.get("param", "") or ""
        dry_run = any(seg.strip().lower() == "dry_run" for seg in param.split(";"))

        prefix = "[DRY RUN] " if dry_run else ""
        log.info("Starting migrate_share_token_columns (dry_run=%s)", dry_run)

        project_ids = [
            p["id"] for p in (
                self.context.rpc_manager.call.project_list(filter_={"create_success": True}) or []
            )
        ]
        would_apply = 0
        applied = 0
        skipped = 0
        errors = []

        for project_id in project_ids:
            schema = f"p_{project_id}"
            try:
                with db.get_session(project_id) as session:
                    # Determine which columns are missing for this project
                    missing = []
                    for col_name, col_ddl in COLUMNS:
                        exists = session.execute(text(
                            "SELECT EXISTS ("
                            "  SELECT 1 FROM information_schema.columns"
                            f"  WHERE table_schema = '{schema}'"
                            "  AND table_name = 'chat_conversation_share_tokens'"
                            f"  AND column_name = '{col_name}'"
                            ")"
                        )).scalar()
                        if not exists:
                            missing.append((col_name, col_ddl))

                    if not missing:
                        log.info(
                            "%smigrate_share_token_columns: project %s — all columns present, skip",
                            prefix, project_id,
                        )
                        skipped += 1
                        continue

                    col_list = ", ".join(c for c, _ in missing)
                    log.info(
                        "%smigrate_share_token_columns: project %s — %s: %s",
                        prefix, project_id,
                        "would add" if dry_run else "adding",
                        col_list,
                    )

                    if dry_run:
                        would_apply += 1
                        continue

                    for _, col_ddl in missing:
                        session.execute(text(
                            f"ALTER TABLE {schema}.chat_conversation_share_tokens {col_ddl}"
                        ))
                    session.commit()
                    applied += 1

            except Exception as exc:  # pylint: disable=W0703
                err = f"project {project_id}: {exc}"
                log.warning("migrate_share_token_columns: %s", err)
                errors.append(err)

        log.info(
            "%sExiting migrate_share_token_columns: applied=%s would_apply=%s skipped=%s errors=%s",
            prefix, applied, would_apply, skipped, len(errors),
        )
        return {
            "ok": not errors,
            "applied": would_apply if dry_run else applied,
            "skipped": skipped,
            "errors": errors,
            "dry_run": dry_run,
        }

    @web.method()
    def migrate_project_chat_config(self, *args, **kwargs):
        """Admin task (R-2.0.7): migrate legacy chat configuration to chat templates.

        Two-step migration per project:

        Step 1 — Legacy config record (configurations table):
          Ensures every project has a 'project_chat_config' record in the configurations
          plugin. Projects that already have one are left untouched.

        Step 2 — Chat templates table:
          Seeds the new chat_templates table from the existing project_chat_config record.
          For each project with no chat_templates rows yet, creates one "Default" template
          (is_default=True) whose participants are mapped from the legacy format
          (entity_id -> id). If the project has no config or an empty participant list,
          an empty "Default" template is created so every project has at least one template.
          Projects that already have chat_templates rows are skipped (idempotent).

        Idempotent: safe to run multiple times.

        Param format:
            "project_id=<all|N>[;dry_run]"

        Examples:
            "project_id=all;dry_run"  - preview which projects would be changed
            "project_id=all"          - run full migration across all projects
            "project_id=3;dry_run"    - dry run for project 3 only
            "project_id=3"            - migrate project 3 only

        Always run with dry_run first to verify expected changes.
        """
        import time as _time  # pylint: disable=C0415
        from tools import db  # pylint: disable=C0415
        from sqlalchemy import text  # pylint: disable=C0415
        from ..models.chat_template import ChatTemplate  # pylint: disable=C0415

        param = kwargs.get("param", "") or ""
        dry_run = False
        project_id_filter = None

        for seg in [s.strip() for s in param.split(";")]:
            seg_lower = seg.lower()
            if seg_lower.startswith("project_id="):
                value = seg[len("project_id="):].strip()
                if value.lower() != "all":
                    try:
                        project_id_filter = int(value)
                    except ValueError:
                        log.error("migrate_project_chat_config: invalid project_id '%s'", value)
                        return {"error": f"invalid project_id: '{value}'"}
            elif seg_lower == "dry_run":
                dry_run = True

        prefix = "[DRY RUN] " if dry_run else ""
        log.info(
            "Starting migrate_project_chat_config (dry_run=%s, project_id_filter=%s)",
            dry_run, project_id_filter,
        )
        start_ts = _time.time()

        try:
            if project_id_filter is not None:
                all_projects = self.context.rpc_manager.call.project_list(
                    filter_={"create_success": True}
                ) or []
                if not any(p["id"] == project_id_filter for p in all_projects):
                    log.error(
                        "migrate_project_chat_config: project_id %s does not exist",
                        project_id_filter,
                    )
                    return {"error": f"project_id {project_id_filter} does not exist"}
                projects = [{"id": project_id_filter}]
            else:
                projects = self.context.rpc_manager.call.project_list(
                    filter_={"create_success": True}
                ) or []
        except Exception:  # pylint: disable=W0703
            log.exception("migrate_project_chat_config: failed to list projects")
            return {"error": "failed to list projects"}

        rpc = self.context.rpc_manager.call

        # Step 1 counters
        already_had_config = 0
        config_created = 0
        # Step 2 counters
        templates_skipped = 0
        templates_seeded = 0
        errors = 0

        for project in projects:
            project_id = project["id"]
            try:
                # --- Step 1: ensure legacy config record exists ---
                existing_cfg = rpc.configurations_get_first_filtered_project(
                    project_id=project_id,
                    filter_fields={
                        "type": "project_chat_config",
                        "elitea_title": f"project_chat_config_{project_id}",
                    },
                )
                if existing_cfg is not None:
                    already_had_config += 1
                    log.info(
                        "%smigrate_project_chat_config: project %s — legacy config already exists",
                        prefix, project_id,
                    )
                else:
                    log.info(
                        "%smigrate_project_chat_config: project %s — %s empty legacy config record",
                        prefix, project_id,
                        "would create" if dry_run else "creating",
                    )
                    if not dry_run:
                        rpc.configurations_create_if_not_exists(
                            payload={
                                "project_id": project_id,
                                "elitea_title": f"project_chat_config_{project_id}",
                                "label": "Chat Default Configuration",
                                "type": "project_chat_config",
                                "data": {"chat_config": {"participants": []}},
                            }
                        )
                        existing_cfg = {"data": {"chat_config": {"participants": []}}}
                    config_created += 1

                # --- Step 2: seed chat_templates from legacy config ---
                with db.get_session(project_id) as session:
                    table_exists = session.execute(
                        text("SELECT to_regclass(:name)"),
                        {"name": f"p_{project_id}.chat_templates"},
                    ).scalar() is not None
                    if not table_exists:
                        log.info(
                            "%smigrate_project_chat_config: project %s — %s chat_templates table",
                            prefix, project_id,
                            "would create" if dry_run else "creating",
                        )
                        if dry_run:
                            templates_seeded += 1
                            continue
                        session.execute(text(_CHAT_TEMPLATES_DDL.format(pid=project_id)))
                        session.commit()

                    existing_count = session.query(ChatTemplate).count()
                    if existing_count > 0:
                        log.info(
                            "%smigrate_project_chat_config: project %s — already has %s template(s), skip step 2",
                            prefix, project_id, existing_count,
                        )
                        templates_skipped += 1
                        continue

                    participants = []
                    if existing_cfg and existing_cfg.get("data") and existing_cfg["data"].get("chat_config"):
                        old_parts = existing_cfg["data"]["chat_config"].get("participants") or []
                        for p in old_parts:
                            participants.append({
                                "id": p.get("entity_id"),
                                "name": p.get("name"),
                                "entity_name": p.get("entity_name"),
                                "project_id": p.get("project_id", project_id),
                                "agent_type": p.get("agent_type"),
                            })

                    log.info(
                        "%smigrate_project_chat_config: project %s — %s 'Default' template with %s participant(s)",
                        prefix, project_id,
                        "would seed" if dry_run else "seeding",
                        len(participants),
                    )
                    if not dry_run:
                        session.add(ChatTemplate(
                            name="Default",
                            participants=participants,
                            is_default=True,
                        ))
                        session.commit()
                    templates_seeded += 1

            except Exception:  # pylint: disable=W0703
                log.exception(
                    "%smigrate_project_chat_config: error in project %s", prefix, project_id
                )
                errors += 1

        end_ts = _time.time()
        log.info(
            "%sExiting migrate_project_chat_config — already_had_config=%s config_%s=%s "
            "templates_skipped=%s templates_%s=%s errors=%s (duration=%ss)",
            prefix, already_had_config,
            "would_create" if dry_run else "created", config_created,
            templates_skipped,
            "would_seed" if dry_run else "seeded", templates_seeded,
            errors, round(end_ts - start_ts, 2),
        )
        return {
            "dry_run": dry_run,
            "already_had_config": already_had_config,
            "config_created" if not dry_run else "config_would_create": config_created,
            "templates_skipped": templates_skipped,
            "templates_seeded" if not dry_run else "templates_would_seed": templates_seeded,
            "errors": errors,
        }


def _run_chat_cleanup_dup_msgs(  # pylint: disable=R0913,R0914
    project_id, conversation_arg, dry_run, prefix,
    db, ConversationMessageGroup, TextMessageItem,
    Conversation, update_conversation_meta,
):
    """Core logic for chat_cleanup_dup_msgs, separated for readability."""
    with db.get_session(project_id) as session:
        # --- Resolve conversation ---
        try:
            conv_id = int(conversation_arg)
            conversation = session.query(Conversation).filter(
                Conversation.id == conv_id
            ).first()
        except ValueError:
            conversation = session.query(Conversation).filter(
                Conversation.uuid == conversation_arg
            ).first()

        if not conversation:
            log.error("%sConversation not found: %s", prefix, conversation_arg)
            return {"error": "conversation not found"}

        conversation_id = conversation.id
        log.info("%sConversation: id=%s, name='%s'", prefix, conversation_id, conversation.name)

        # --- Fetch all message groups with text content ---
        groups = (
            session.query(ConversationMessageGroup)
            .filter(ConversationMessageGroup.conversation_id == conversation_id)
            .order_by(ConversationMessageGroup.created_at)
            .all()
        )

        # Build fingerprint map: group_id -> (item_count, item_types, text_content)
        # This ensures multimodal messages (text + attachments) only match if
        # they have the exact same structure, not just identical text.
        from ..models.message_items.base import MessageItem  # pylint: disable=C0415
        fingerprint_map = {}
        for g in groups:
            items = (
                session.query(MessageItem)
                .filter(MessageItem.message_group_id == g.id)
                .order_by(MessageItem.order_index)
                .all()
            )
            item_types = tuple(it.item_type for it in items)
            text_item = (
                session.query(TextMessageItem)
                .filter(TextMessageItem.message_group_id == g.id)
                .first()
            )
            text_content = text_item.content if text_item else ""
            fingerprint_map[g.id] = (len(items), item_types, text_content)

        log.info("%sTotal message groups: %d", prefix, len(groups))

        # --- Detect duplicate clusters ---
        # Only strictly adjacent messages with same author, content, AND created_at
        # are duplicates. [a,a,b,b] = 2 dup pairs; [a,b,c,a,b] = no dups.
        # The created_at check prevents false positives when a user legitimately
        # sends the same message twice at different times.
        remove_ids = set()
        keep_map = {}  # removed_id -> kept_id (for reply_to remapping)

        i = 0
        while i < len(groups):
            # Collect a run of adjacent messages with identical author+timestamp+fingerprint
            run = [groups[i]]
            while i + 1 < len(groups) \
                    and groups[i + 1].author_participant_id == run[0].author_participant_id \
                    and groups[i + 1].created_at == run[0].created_at \
                    and fingerprint_map[groups[i + 1].id] == fingerprint_map[run[0].id]:
                i += 1
                run.append(groups[i])

            if len(run) > 1:
                max_id = max(g.id for g in run)
                for g in run:
                    if g.id != max_id:
                        remove_ids.add(g.id)
                        keep_map[g.id] = max_id

            i += 1

        if not remove_ids:
            log.info("%sNo duplicates found.", prefix)
            return {"duplicates_found": 0}

        log.info(
            "%sDuplicates detected: %d messages to remove (keeping %d)",
            prefix, len(remove_ids), len(groups) - len(remove_ids),
        )

        # --- Identify reply_to remaps needed ---
        remaps = {}  # surviving_msg_id -> (old_reply_to, new_reply_to)
        for g in groups:
            if g.id in remove_ids:
                continue
            if g.reply_to_id and g.reply_to_id in remove_ids:
                new_target = keep_map.get(g.reply_to_id)
                if new_target:
                    remaps[g.id] = (g.reply_to_id, new_target)

        # --- Log details ---
        for rid in sorted(remove_ids):
            kept = keep_map[rid]
            _item_count, _item_types, text = fingerprint_map[rid]
            log.info(
                "%s  REMOVE id=%d (kept duplicate id=%d, items=%s, content='%s')",
                prefix, rid, kept, list(_item_types), text[:60],
            )

        for msg_id, (old_target, new_target) in remaps.items():
            log.info(
                "%s  REMAP id=%d: reply_to %d -> %d",
                prefix, msg_id, old_target, new_target,
            )

        log.info(
            "%sSummary: %d duplicates to remove, %d reply_to remaps, "
            "%d messages before, %d messages after",
            prefix, len(remove_ids), len(remaps),
            len(groups), len(groups) - len(remove_ids),
        )

        if dry_run:
            return {
                "dry_run": True,
                "duplicates_found": len(remove_ids),
                "reply_to_remaps": len(remaps),
                "messages_before": len(groups),
                "messages_after": len(groups) - len(remove_ids),
            }

        # --- Live run: apply changes ---
        # Step 1: Remap reply_to_id on surviving messages
        for msg_id, (_old, new_target) in remaps.items():
            session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.id == msg_id
            ).update(
                {ConversationMessageGroup.reply_to_id: new_target},
                synchronize_session=False,
            )
        if remaps:
            session.flush()
            log.info("Remapped %d reply_to_id pointers", len(remaps))

        # Step 2: Delete message items first, then message groups
        # (ORM bulk delete doesn't trigger FK cascade)
        from ..models.message_items.base import MessageItem  # pylint: disable=C0415
        session.query(MessageItem).filter(
            MessageItem.message_group_id.in_(remove_ids)
        ).delete(synchronize_session=False)
        deleted = session.query(ConversationMessageGroup).filter(
            ConversationMessageGroup.id.in_(remove_ids)
        ).delete(synchronize_session=False)
        session.commit()
        log.info("Deleted %d duplicate message groups", deleted)

        # Step 3: Reset context_analytics
        try:
            update_conversation_meta(project_id, conversation_id, {'context_analytics': None})
            log.info("Reset context_analytics for conversation %d", conversation_id)
        except Exception:  # pylint: disable=W0703
            log.exception("Failed to reset context_analytics")

        return {
            "dry_run": False,
            "duplicates_removed": deleted,
            "reply_to_remaps": len(remaps),
            "messages_before": len(groups),
            "messages_after": len(groups) - len(remove_ids),
        }


def _run_ado_project_migration(  # pylint: disable=R0913,R0914
    project_id, dry_run, prefix,
    db, EliteATool, Configuration,
):
    """Core logic for migrate_ado_project_to_toolkit, separated for readability.

    Migration #3620: Move 'project' from ADO configuration to toolkit level.

    This migration:
    1. Finds ADO toolkits (ado_boards, ado_repos, ado_wiki, ado_plans, etc.)
    2. For each toolkit without 'project' in settings:
       - Looks up the referenced ADO configuration by elitea_title
       - Copies 'project' from configuration.data to toolkit.settings
    3. After ALL toolkits are updated, removes 'project' from ADO configurations

    The migration is transactional per-project: if any toolkit fails to update,
    the entire project is rolled back and configurations are not modified.
    """
    from copy import deepcopy  # pylint: disable=C0415
    from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415

    # ADO toolkit types that need project at toolkit level
    ADO_TOOLKIT_TYPES = (
        'ado_boards', 'ado_repos', 'ado_wiki', 'ado_plans',
        'azure_devops_plans', 'azure_devops_wiki'
    )

    results = {
        "toolkits_migrated": 0,
        "toolkits_skipped": 0,
        "configurations_cleaned": 0,
        "errors": []
    }

    with db.with_project_schema_session(project_id) as session:
        # Step 1: Find all ADO toolkits
        toolkits = session.query(EliteATool).filter(
            EliteATool.type.in_(ADO_TOOLKIT_TYPES)
        ).all()

        if not toolkits:
            return results

        # Track which configurations need cleanup (only after all toolkits succeed)
        configs_to_clean = set()

        # Step 2: Copy project from configuration to toolkit
        for toolkit in toolkits:
            settings = toolkit.settings or {}

            # Skip if toolkit already has project
            if settings.get('project'):
                results["toolkits_skipped"] += 1
                continue

            # Get ADO configuration reference
            ado_config_ref = settings.get('ado_configuration')
            if not ado_config_ref:
                log.warning(
                    "%sproject %s, toolkit id=%s (%s): no ado_configuration reference, skipping",
                    prefix, project_id, toolkit.id, toolkit.type
                )
                results["toolkits_skipped"] += 1
                continue

            elitea_title = ado_config_ref.get('elitea_title')
            if not elitea_title:
                log.warning(
                    "%sproject %s, toolkit id=%s (%s): no elitea_title in ado_configuration, skipping",
                    prefix, project_id, toolkit.id, toolkit.type
                )
                results["toolkits_skipped"] += 1
                continue

            # Find the configuration
            configuration = session.query(Configuration).filter(
                Configuration.elitea_title == elitea_title
            ).first()

            if not configuration:
                log.warning(
                    "%sproject %s, toolkit id=%s (%s): configuration '%s' not found, skipping",
                    prefix, project_id, toolkit.id, toolkit.type, elitea_title
                )
                results["toolkits_skipped"] += 1
                continue

            config_data = configuration.data or {}
            project_value = config_data.get('project')

            if not project_value:
                log.warning(
                    "%sproject %s, toolkit id=%s (%s): configuration '%s' has no 'project' field, skipping",
                    prefix, project_id, toolkit.id, toolkit.type, elitea_title
                )
                results["toolkits_skipped"] += 1
                continue

            log.info(
                "%sproject %s, toolkit id=%s (%s): copying project='%s' from config '%s'",
                prefix, project_id, toolkit.id, toolkit.type, project_value, elitea_title
            )

            if not dry_run:
                new_settings = deepcopy(settings)
                new_settings['project'] = project_value
                toolkit.settings = new_settings
                flag_modified(toolkit, 'settings')

            results["toolkits_migrated"] += 1
            configs_to_clean.add(configuration.id)

        # Step 3: Remove 'project' from ADO configurations (only if all toolkits succeeded)
        if configs_to_clean:
            for config_id in configs_to_clean:
                configuration = session.query(Configuration).filter(
                    Configuration.id == config_id
                ).first()

                if configuration and configuration.data and 'project' in configuration.data:
                    log.info(
                        "%sproject %s, config id=%s ('%s'): removing 'project' field",
                        prefix, project_id, configuration.id, configuration.elitea_title
                    )

                    if not dry_run:
                        new_data = deepcopy(configuration.data)
                        del new_data['project']
                        configuration.data = new_data
                        flag_modified(configuration, 'data')

                    results["configurations_cleaned"] += 1

        if not dry_run:
            session.commit()

    return results


def _sharepoint_site_url_from_credential(settings, credentials_by_title):
    """The credential's site_url for a SharePoint toolkit that has none of its own, else ``None``."""
    if (settings.get("site_url") or "").strip():
        return None
    reference = settings.get("sharepoint_configuration") or {}
    credential = credentials_by_title.get(reference.get("elitea_title"))
    site_url = ((credential or {}).get("site_url") or "").strip()
    return site_url or None


def _run_sharepoint_site_url_migration(  # pylint: disable=R0913
    project_id, dry_run, prefix, db, EliteATool, Configuration,
):
    """Core of migrate_sharepoint_site_url_to_toolkit (#7197): one project, one transaction."""
    from copy import deepcopy  # pylint: disable=C0415
    from sqlalchemy.orm.attributes import flag_modified  # pylint: disable=C0415

    results = {"toolkits_migrated": 0, "toolkits_skipped": 0}
    with db.with_project_schema_session(project_id) as session:
        toolkits = session.query(EliteATool).filter(EliteATool.type == "sharepoint").all()
        if not toolkits:
            return results
        credentials_by_title = {
            configuration.elitea_title: configuration.data or {}
            for configuration in session.query(Configuration).filter(Configuration.type == "sharepoint").all()
        }
        for toolkit in toolkits:
            settings = toolkit.settings or {}
            site_url = _sharepoint_site_url_from_credential(settings, credentials_by_title)
            if site_url is None:
                results["toolkits_skipped"] += 1
                continue
            log.info("%sproject %s, toolkit id=%s: site_url='%s' from its credential",
                     prefix, project_id, toolkit.id, site_url)
            if not dry_run:
                new_settings = deepcopy(settings)
                new_settings["site_url"] = site_url
                toolkit.settings = new_settings
                flag_modified(toolkit, "settings")
            results["toolkits_migrated"] += 1
        if not dry_run:
            session.commit()
    return results


# --- backfill_published_fork_metadata (EliteaAI/elitea_issues#7788) -------------------------------------------------
# A version published before #7788 holds no description for the pipelines and agents nested in it. It is read back from
# the original entity named in the version's meta (source_project_id, source_application_id, source_version_id), as the
# original is today. Editor notes are author-only and never reach a published version, so they are not read. Only a
# missing value the original still has is copied, so nothing is overwritten or blanked and a second run finds nothing
# to do. The original may be gone (its project, its version, or a nested entity): each case skips only what cannot be
# read.
_FORK_SNAPSHOT_META_KEY = "fork_pipelines"
_BACKFILL_REPORT_ROWS = 500


def _backfill_text(value):
    return value.strip() if isinstance(value, str) and value.strip() else None


def _backfill_signature(node):
    return node.get("name"), node.get("agent_type") or (node.get("version") or {}).get("agent_type")


def _backfill_unique_nodes(nodes):
    """Signature -> node for the signatures exactly one node holds. The snapshot keeps no source id, so two nested
    entities that share a name and type cannot be told apart and neither is matched."""
    seen, ambiguous = {}, set()
    for node in nodes:
        signature = _backfill_signature(node)
        if signature in seen:
            ambiguous.add(signature)
        seen[signature] = node
    return {signature: node for signature, node in seen.items() if signature not in ambiguous}


def _is_legacy_published_version(meta, created_at=None, before=None):
    """A version is legacy when a snapshot node has no `description` key (publishing now always writes one). Only a
    version with a pipeline snapshot has nested entities to fill, so a version without one has nothing to do."""
    nodes = (meta.get(_FORK_SNAPSHOT_META_KEY) or {}).get("nodes") or []
    return any(isinstance(node, dict) and "description" not in node for node in nodes)


def _plan_published_fork_backfill(published_meta, source_nodes):
    """``(new_meta, filled)``: the meta the published version should have, and what was filled."""
    meta = deepcopy(published_meta)
    filled = {"nodes": [], "unmatched": []}

    snapshot_nodes = [n for n in (meta.get(_FORK_SNAPSHOT_META_KEY) or {}).get("nodes") or [] if isinstance(n, dict)]
    sources = _backfill_unique_nodes(source_nodes or [])
    published_unique = _backfill_unique_nodes(snapshot_nodes)
    for node in snapshot_nodes:
        if "description" in node:
            continue
        signature = _backfill_signature(node)
        source = sources.get(signature) if published_unique.get(signature) is node else None
        if source is None:
            # Deleted, renamed, retyped or ambiguous: the node stays as it was published.
            filled["unmatched"].append(node.get("name"))
            continue
        description = _backfill_text(source.get("description"))
        if description:
            node["description"] = description
            filled["nodes"].append(node.get("name"))
    return meta, filled


def _read_backfill_source(link):
    """``(why_not, nodes)``: the pipeline nodes of the original, or why they cannot be read."""
    from ..utils.publish_utils import _collect_pipeline_graph, _load_version_with_tools  # pylint: disable=C0415

    project_id = link["source_project_id"]
    try:
        with db.get_session(project_id) as session:
            version = _load_version_with_tools(session, link["source_version_id"])
            if version is None:
                return "source_version_deleted", None
            if version.application_id != link["source_application_id"]:
                return "source_mismatch", None
            version_dict = version.to_dict()
        nodes = _collect_pipeline_graph(project_id, version_dict.get("tools") or [])["nodes"]
    except Exception:  # pylint: disable=W0703
        # A deleted project has no schema to read; an unreadable one is tried again by the next run.
        log.warning("backfill_published_fork_metadata: source project %s unreadable", project_id, exc_info=True)
        return "source_project_unavailable", None
    return None, nodes


def _backfill_published_version(public_project_id, version_id, dry_run):
    """The report row of one published or embedded version."""
    from ..models.all import ApplicationVersion  # pylint: disable=C0415

    row = {"version_id": version_id}
    with db.get_session(public_project_id) as session:
        version = session.query(ApplicationVersion).get(version_id)
        if version is None:
            return {**row, "outcome": "published_version_gone"}
        meta = deepcopy(dict(version.meta or {}))
    link = {key: meta.get(key) for key in ("source_project_id", "source_application_id", "source_version_id")}
    if not all(link.values()):
        return {**row, "outcome": "no_source_link"}
    if not _is_legacy_published_version(meta):
        return {**row, "outcome": "not_legacy"}

    why_not, source_nodes = _read_backfill_source(link)
    if why_not:
        return {**row, "outcome": why_not}
    new_meta, filled = _plan_published_fork_backfill(meta, source_nodes)
    row["filled"] = filled
    if new_meta == meta:
        return {**row, "outcome": "nothing_to_fill"}
    if not dry_run:
        with db.get_session(public_project_id) as session:
            version = session.query(ApplicationVersion).get(version_id)
            if version is None:
                return {**row, "outcome": "published_version_gone"}
            version.meta = new_meta  # a new dict: the JSONB column does not track a change inside the old one
            session.commit()
    return {**row, "outcome": "filled"}


def _run_published_fork_backfill(public_project_id, dry_run, limit=None, after_id=0):
    """Backfill the published and embedded versions with an id above ``after_id``, at most ``limit`` of them (all when
    None), lowest id first. ``next_after_id`` is the ``after_id`` to continue with, None when the run reached the end."""
    from ..models.all import ApplicationVersion  # pylint: disable=C0415
    from ..models.enums.all import PublishStatus  # pylint: disable=C0415

    with db.get_session(public_project_id) as session:
        query = session.query(ApplicationVersion.id).filter(
            ApplicationVersion.status.in_([PublishStatus.published, PublishStatus.embedded]),
            ApplicationVersion.id > after_id,
        ).order_by(ApplicationVersion.id)
        if limit is not None:
            query = query.limit(limit + 1)  # one more tells whether the run reached the end
        version_ids = [version_id for (version_id,) in query.all()]
    more = limit is not None and len(version_ids) > limit
    version_ids = version_ids[:limit] if more else version_ids

    outcomes, rows, failed = {}, [], []
    for version_id in version_ids:
        try:
            row = _backfill_published_version(public_project_id, version_id, dry_run)
        except Exception:  # pylint: disable=W0703
            log.exception("backfill_published_fork_metadata: version %s failed", version_id)
            failed.append(version_id)
            continue
        outcomes[row["outcome"]] = outcomes.get(row["outcome"], 0) + 1
        if row["outcome"] != "not_legacy":
            rows.append(row)
    return {
        "dry_run": dry_run, "scanned": len(version_ids), "outcomes": outcomes,
        "failed": failed, "rows": rows[:_BACKFILL_REPORT_ROWS], "rows_truncated": len(rows) > _BACKFILL_REPORT_ROWS,
        "next_after_id": version_ids[-1] if more else None,
    }


def _parse_project_param(task, param, usage, extra_keys=()):
    """``(values, None)`` or ``(None, readable error)`` for ``project_id=<all|N>[;dry_run][;key=value]``.
    ``values["project_id"]`` is ``"all"`` or the number."""
    values = {"dry_run": False}
    for seg in [s.strip() for s in param.split(";")]:
        key, sep, value = seg.partition("=")
        key, value = key.strip().lower(), value.strip()
        if seg.lower() == "dry_run":
            values["dry_run"] = True
        elif key == "project_id" and sep:
            if value.lower() == "all":
                values[key] = "all"
                continue
            try:
                values[key] = int(value)
            except ValueError:
                log.error("%s: invalid project_id '%s'", task, value)
                return None, f"invalid project_id: '{value}'"
        elif key in extra_keys and sep:
            values[key] = value
    if "project_id" not in values:
        log.error("%s: project_id= is required", task)
        return None, f"project_id= is required. Format: {usage}"
    return values, None


def _requested_project_id(param):
    for segment in (param or "").split(";"):
        key, _, value = segment.partition("=")
        value = value.strip()
        if key.strip().lower() != "project_id" or value.lower() == "all":
            continue
        try:
            return int(value)
        except ValueError:
            log.warning("invalid project_id '%s', scanning all projects", value)
    return None


def _target_project_ids(rpc_manager, param):
    project_id = _requested_project_id(param)
    if project_id is not None:
        return [project_id]
    projects = rpc_manager.call.project_list(filter_={"create_success": True}) or []
    return [project["id"] for project in projects]
