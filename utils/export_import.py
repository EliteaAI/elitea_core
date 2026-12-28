import base64
from collections import defaultdict
from copy import deepcopy
from io import BytesIO
import json
from typing import List, Dict, Any
import uuid
import zipfile

import yaml

from ..models.all import Application, ApplicationVersion
from ..models.elitea_tools import EliteATool
from ..models.enums.all import PublishStatus
from sqlalchemy.orm import joinedload, selectinload

from tools import db, rpc_tools, serialize
from pylon.core.tools import log

from .export_import_utils import slugify
from .skill_export_import import build_embedded_skill_frontmatter
from .skill_files import (
    SkillFileContentMissingError, SkillFileContentUnavailableError, SkillVersionExportMissingError,
    SkillVersionExportUnavailableError, list_version_manifest,
    read_version_contents,
)
from .toolkit_meta import drop_index_schedules
from .discovery_switch import DISCOVERY_OFF_KEY, is_discovery_off
from .trigger_write_rule import strip_trigger_secrets
from .utils import get_public_project_id

from ..models.pd.application import (
    ApplicationExportModel,
)
from ..models.pd.export_import import ApplicationForkModel
from ..models.pd.tool import ToolExportDetails, ToolForkDetails
from ..models.skill import Skill, SkillVersion
from ..models.pd.skill import SkillExportModel


def _export_compound_application_tools(
    res,
    project_id: int,
    user_id: int,
    forked: bool = False,
    data_done: dict = None,
    follow_version_ids: set = None,
):
    tool_ids = defaultdict(set)
    toolkit_ref_app_version_ids = set()
    # Track applications already exported but needing additional versions
    extra_version_ids = set()
    for tool in res.get('toolkits', []):
        tool_type_name = tool['type']
        if tool_type_name in ('application',):
            ref_field_name = f'{tool_type_name}_id'
            id_ = tool['settings'][ref_field_name]
            if id_ not in data_done[ref_field_name]:
                tool_ids[tool_type_name].add(id_)
                # Always track child agent version IDs when version filtering is active
                # This ensures we only export the specific version referenced by the parent
                if follow_version_ids is not None and tool_type_name == 'application':
                    child_version_id = tool['settings'].get('application_version_id', None)
                    if child_version_id is not None:
                        toolkit_ref_app_version_ids.add(child_version_id)
            elif follow_version_ids is not None and tool_type_name == 'application':
                # Application already exported at a higher level, but check if this
                # specific version was included. This handles the case where the same
                # agent is used at different hierarchy levels with different versions.
                child_version_id = tool['settings'].get('application_version_id', None)
                if child_version_id is not None and child_version_id not in data_done.get('application_version_id', {}):
                    extra_version_ids.add(child_version_id)
                    tool_ids[tool_type_name].add(id_)

    # recursive export of all found applications-tools
    if tool_ids['application']:
        # If parent has version filtering, pass the collected child version IDs
        # If parent exports all versions (None), child agents also export all versions
        child_follow_version_ids = (toolkit_ref_app_version_ids | extra_version_ids) if follow_version_ids is not None else None
        tools_result = _export_application_main(
                           project_id=project_id,
                           user_id=user_id,
                           application_ids=tool_ids['application'],
                           forked=forked,
                           data_done=data_done,
                           follow_version_ids=child_follow_version_ids,
                       )

        if not tools_result['ok']:
            return tools_result

        # Merge results: for applications that were already in res (extra versions case),
        # append the new versions to the existing entry instead of adding a duplicate
        if extra_version_ids:
            existing_apps = {app.get('import_uuid'): app for app in res.get('applications', [])}
            new_apps = []
            for app in tools_result.get('applications', []):
                existing = existing_apps.get(app.get('import_uuid'))
                if existing:
                    existing['versions'].extend(app['versions'])
                else:
                    new_apps.append(app)
            if new_apps:
                res.setdefault('applications', []).extend(new_apps)
            if toolkits := tools_result.get('toolkits'):
                res.setdefault('toolkits', []).extend(toolkits)
            if skills := tools_result.get('skills'):
                res.setdefault('skills', []).extend(skills)
            if warnings := tools_result.get('warnings'):
                res.setdefault('warnings', []).extend(warnings)
        else:
            for entity in ('applications', 'toolkits', 'skills', 'warnings'):
                if ent_res := tools_result.get(entity):
                    res.setdefault(entity, []).extend(ent_res)

    return res


PUBLISHED_TOOLKITS_META_KEY = 'fork_toolkits'
_PUBLISH_SNAPSHOT_STATUSES = frozenset({PublishStatus.published, PublishStatus.embedded})


def export_version_toolkit(
    tool: dict, project_id: int, user_id: int, forked: bool, validation_context: dict = None,
) -> dict:
    tool['project_id'] = project_id
    tool['user_id'] = user_id
    result_model = ToolExportDetails if not forked else ToolForkDetails
    details = result_model.model_validate(tool, context=validation_context)
    if forked:
        details.owner_id = project_id
        details.set_agent_type(project_id)
    details.fix_name(project_id)
    toolkit_dict = details.model_dump()
    if 'settings' in toolkit_dict and toolkit_dict['settings'].get('selected_tools'):
        toolkit_dict['selected_tools'] = toolkit_dict['settings']['selected_tools']
    if 'settings' in toolkit_dict:
        toolkit_dict['settings'] = _filter_internal_keys(
            _sanitize_mcp_headers(
                _sanitize_pgvector_configuration(toolkit_dict['settings'])
            )
        )
    return toolkit_dict


def _holds_publish_snapshot(project_id: int, version_status) -> bool:
    return project_id == get_public_project_id() and version_status in _PUBLISH_SNAPSHOT_STATUSES


def _pop_published_toolkits(version: dict) -> list:
    return (version.get('meta') or {}).pop(PUBLISHED_TOOLKITS_META_KEY, None) or []


def _attach_toolkits(version: dict, published_toolkits: list, toolkits: list) -> None:
    if not published_toolkits:
        return
    version_tools = version.get('tools') or []
    for toolkit in published_toolkits:
        toolkits.append(deepcopy(toolkit))
        version_tools.append({'import_uuid': toolkit['import_uuid']})
    version['tools'] = version_tools


PUBLISHED_PIPELINES_META_KEY = 'fork_pipelines'
_FORK_PIPELINE_APPLICATIONS = 'fork_pipeline_applications'
_FORK_PIPELINE_TOOLKITS = 'fork_pipeline_toolkits'
_FORK_NODE_VERSION_FIELDS = (
    'instructions', 'agent_type', 'llm_settings', 'variables', 'tags',
    'welcome_message', 'conversation_starters', 'pipeline_settings',
)


def _pop_published_pipelines(version: dict) -> dict:
    pipelines = (version.get('meta') or {}).pop(PUBLISHED_PIPELINES_META_KEY, None)
    return pipelines if isinstance(pipelines, dict) else {}


def _fork_uuid(*parts) -> str:
    """Stable per-published-version id, so a fork payload links the same way on every export."""
    return str(uuid.uuid5(uuid.NAMESPACE_OID, ':'.join(str(part) for part in parts)))


def _fork_pipeline_application(node: dict, app_uuid: str, version_uuid: str, tool_refs: list) -> dict:
    version = {key: deepcopy(node['version'][key]) for key in _FORK_NODE_VERSION_FIELDS if key in node['version']}
    meta = deepcopy(node['version'].get('meta') or {})
    meta['icon_meta'] = {}
    return {
        'name': node['name'],
        'description': node.get('description') or '',
        'import_uuid': app_uuid,
        'original_exported': False,
        'versions': [{
            **version,
            'name': 'base',
            'import_version_uuid': version_uuid,
            'meta': meta,
            'tools': tool_refs,
        }],
    }


def _attach_pipelines(version: dict, pipelines: dict, data_done: dict) -> None:
    """Add a published version's pipeline graph to a fork export, linked to the forked agent as sub-agents.

    The graph lives in the version meta as flat nodes (a pipeline or an agent each) that name their
    toolkits and the nodes they call, so a node reached twice is created once. The ids it carries are
    local to the snapshot; the ones the payload needs are derived from the published version id.
    """
    attached = pipelines.get('attached') or []
    nodes = {
        node['key']: node for node in pipelines.get('nodes') or []
        if isinstance(node, dict) and node.get('key') and isinstance(node.get('version'), dict) and node.get('name')
    }
    if not attached or not nodes:
        return
    scope = version.get('id')
    applications = data_done[_FORK_PIPELINE_APPLICATIONS]
    toolkits = data_done[_FORK_PIPELINE_TOOLKITS]
    in_progress = set()

    def add_application(key: str) -> None:
        app_uuid = _fork_uuid('app', scope, key)
        if app_uuid in applications or key in in_progress:
            return
        in_progress.add(key)
        node = nodes[key]
        tool_refs = []
        for toolkit in node.get('toolkits') or []:
            toolkits.setdefault(toolkit['import_uuid'], deepcopy(toolkit))
            tool_refs.append({'import_uuid': toolkit['import_uuid']})
        for link in node.get('links') or []:
            if link.get('key') in nodes:
                tool_refs.append({'import_uuid': add_link(key, link)})
        applications[app_uuid] = _fork_pipeline_application(
            node, app_uuid, _fork_uuid('version', scope, key), tool_refs,
        )
        in_progress.discard(key)

    def add_link(parent_key: str, link: dict) -> str:
        add_application(link['key'])
        tool_uuid = _fork_uuid('link', scope, parent_key, link['key'])
        toolkits.setdefault(tool_uuid, {
            'type': 'application',
            'name': nodes[link['key']]['name'],
            'agent_type': nodes[link['key']].get('agent_type') or nodes[link['key']]['version'].get('agent_type'),
            'import_uuid': tool_uuid,
            'original_exported': False,
            'settings': {
                'import_uuid': _fork_uuid('app', scope, link['key']),
                'import_version_uuid': _fork_uuid('version', scope, link['key']),
                'variables': deepcopy(link.get('variables') or []),
            },
            'selected_tools': [],
            'meta': {},
        })
        return tool_uuid

    version_tools = version.get('tools') or []
    for link in attached:
        if link.get('key') in nodes:
            version_tools.append({'import_uuid': add_link('root', link)})
    version['tools'] = version_tools


def _add_fork_pipelines(result: dict, data_done: dict) -> dict:
    """Append the pipeline entities collected during a fork export; skipped when the export failed."""
    if not result.get('ok'):
        return result
    result['applications'].extend(data_done.get(_FORK_PIPELINE_APPLICATIONS, {}).values())
    # _post_export already removed duplicates, so one the agent and a pipeline share is kept once here too.
    result['toolkits'] = _deduplicate_by_import_uuid(
        result['toolkits'] + list(data_done.get(_FORK_PIPELINE_TOOLKITS, {}).values())
    )
    return result


def _export_application_main(project_id: int, user_id: int, application_ids, forked: bool, data_done: dict, follow_version_ids: set = None):
    with db.get_session(project_id) as session:
        applications = session.query(
            Application
        ).filter(
            Application.id.in_(application_ids),
        ).options(
            selectinload(Application.versions).selectinload(ApplicationVersion.tools),
            selectinload(Application.versions).selectinload(ApplicationVersion.tool_mappings),
            selectinload(Application.versions).selectinload(ApplicationVersion.variables),
            selectinload(Application.versions).selectinload(ApplicationVersion.tags),
            selectinload(Application.versions).selectinload(ApplicationVersion.skill_mappings),
        ).all()

        application_db_ids = {app.id for app in applications}
        for application_id in application_ids:
            if application_id not in application_db_ids:
                if data_done:
                    log.error(f'Toolkit error: no application found by {project_id=} {application_id=}')
                else:
                    return {
                        'ok': False,
                        'msg': f'No application found: {project_id=} {application_id=}'
                    }

        result_model = ApplicationExportModel if not forked else ApplicationForkModel

        applications_serialized = []
        for app in applications:
            app_dict = app.to_json()
            for app_version in app.versions:
                # If follow_version_ids is set (not None), filter to only those versions
                # None means export all versions, empty set means export none (error case)
                if follow_version_ids is not None and app_version.id not in follow_version_ids:
                    continue
                app_version_dict = app_version.to_dict()
                app_dict.setdefault('versions', []).append(app_version_dict)
            if not app_dict.get('versions'):
                return {
                    'ok': False,
                    'msg': f'Application {app.id} has no versions to export'
                }
            app_dict['project_id'] = project_id
            app_dict['user_id'] = user_id
            applications_serialized.append(app_dict)
        applications = deepcopy(applications_serialized)

        result_pd = (result_model.model_validate(app) for app in applications)
        result = [r.model_dump(mode='json') for r in result_pd]

        toolkits = []
        for app in applications_serialized:
            for version in app['versions']:
                for tool in version.get('tools', []):
                    toolkits.append(export_version_toolkit(tool, project_id, user_id, forked))

    version_statuses = {
        version['id']: version.get('status')
        for app in applications_serialized
        for version in app['versions']
    }
    for app in result:
        for version in app['versions']:
            published_toolkits = _pop_published_toolkits(version)
            published_pipelines = _pop_published_pipelines(version)
            if forked and _holds_publish_snapshot(project_id, version_statuses.get(version.get('id'))):
                _attach_toolkits(version, published_toolkits, toolkits)
                _attach_pipelines(version, published_pipelines, data_done)

    for app in result:
        data_done['application_id'][app['id']] = app['import_uuid']
        for version in app['versions']:
            if forked:
                version_id = version.get('id')
            else:
                version_id = version.pop('id')
            data_done['application_version_id'][version_id] = version['import_version_uuid']

    skills = []
    skills_export_error = None
    try:
        skills = _export_skills_main(
            project_id=project_id,
            user_id=user_id,
            applications_serialized=applications_serialized,
            result=result,
            forked=forked,
        )
    except SkillVersionExportUnavailableError:
        raise
    except Exception as ex:
        log.error(f'Skill export error: {ex}')
        skills_export_error = f'Skill export failed: {ex}'

    try:
        compound_res = {
            'ok': True,
            'applications': result,
            'toolkits': toolkits,
        }
        if skills:
            compound_res['skills'] = skills
        if skills_export_error:
            compound_res.setdefault('warnings', []).append(skills_export_error)
        res = _export_compound_application_tools(
            res=compound_res,
            project_id=project_id,
            user_id=user_id,
            forked=forked,
            data_done=data_done,
            follow_version_ids=follow_version_ids,
        )
    except SkillVersionExportUnavailableError:
        raise
    except Exception as ex:
        res = {'ok': False, 'msg': f"Tool error. {ex}"}

    return serialize(res)


def _export_skills_main(
    project_id: int,
    user_id: int,
    applications_serialized: list,
    result: list,
    forked: bool = False,
) -> list:
    """Export skills attached to the given application versions.

    A fork payload lists each version's files by hash, which the import copies from this project; an export file
    carries each file's bytes, so it imports anywhere. A file whose bytes cannot be read fails the whole export,
    naming the skill, version and path."""

    version_skill_refs = {}
    skill_ids = set()

    # result rows and applications_serialized rows are 1:1 in order; pair them
    # and match versions by name to copy raw skills onto the result rows.
    for res_app, raw_app in zip(result, applications_serialized):
        raw_versions_by_name = {v.get('name'): v for v in raw_app.get('versions', [])}
        for res_version in res_app.get('versions', []):
            raw_version = raw_versions_by_name.get(res_version.get('name'))
            if not raw_version:
                continue
            mappings = raw_version.get('skills') or []
            if not mappings:
                continue
            refs = []
            for mapping in mappings:
                sid = mapping.get('skill_id')
                if sid is None:
                    continue
                skill_ids.add(sid)
                refs.append({
                    'skill_id': sid,
                    'version_name': mapping.get('version_name'),
                })
            if refs:
                version_skill_refs[res_version.get('import_version_uuid')] = refs

    if not skill_ids:
        return []

    # Map skill_id -> {selected version names} the exported agents actually use,
    # so only those versions are shipped (not the skill's full version history).
    selected_versions_by_skill_id = {}
    for refs in version_skill_refs.values():
        for ref in refs:
            version_name = ref.get('version_name')
            if version_name:
                selected_versions_by_skill_id.setdefault(ref['skill_id'], set()).add(version_name)

    # Load full skill data for the referenced skills.
    skills_serialized = []
    skill_uuid_by_id = {}
    with db.get_session(project_id) as session:
        skill_objs = session.query(Skill).filter(
            Skill.id.in_(skill_ids),
        ).options(
            selectinload(Skill.versions).selectinload(SkillVersion.tags)
        ).all()

        for skill in skill_objs:
            skill_dict = skill.to_json()
            skill_dict['project_id'] = project_id
            skill_dict['user_id'] = user_id

            # Export only the version(s) the exported agents actually use, so the
            # package isn't bloated with (and import doesn't recreate) the skill's
            # unused version history. Fall back to all versions when the selection
            # can't be matched (e.g. a dangling ref) so the skill still imports
            # and re-attach can warn if needed — never emit an empty list.
            selected_names = selected_versions_by_skill_id.get(skill.id)
            versions = (
                [v for v in skill.versions if v.name in selected_names]
                if selected_names else list(skill.versions)
            )
            if not versions:
                versions = list(skill.versions)

            skill_dict['versions'] = []
            for version in versions:
                version_dict = version.to_json()
                version_dict['tags'] = [t.to_json() for t in version.tags]
                skill_dict['versions'].append(version_dict)
            export_model = SkillExportModel.model_validate(skill_dict)
            export_dict = export_model.model_dump(mode='json')
            # SkillExportModel excludes owner_id and has no entity field, and
            # the version export model omits per-version id/author_id, but
            # fork.py stamps parent lineage from them (same patch-up as
            # build_skill_fork_payload) — without owner_id, forking an exported
            # agent that carries skills fails.
            export_dict['owner_id'] = skill.owner_id
            export_dict['entity'] = 'skills'
            for version, version_export in zip(versions, export_dict['versions']):
                version_export['id'] = version.id
                version_export['author_id'] = version.author_id
                files = _version_files_for_export(session, project_id, skill, version, with_file_bytes=not forked)
                if files:
                    version_export['files'] = files
            skill_uuid_by_id[skill.id] = export_dict['import_uuid']
            skills_serialized.append(export_dict)

    if not skills_serialized:
        return []

    # Rewrite per-version skill refs to use import_uuid (skill id is source-local).
    for res_app in result:
        for res_version in res_app.get('versions', []):
            refs = version_skill_refs.get(res_version.get('import_version_uuid'))
            if not refs:
                continue
            resolved = []
            for ref in refs:
                import_uuid = skill_uuid_by_id.get(ref['skill_id'])
                if not import_uuid:
                    continue
                resolved.append({
                    'import_uuid': import_uuid,
                    'version_name': ref.get('version_name'),
                })
            if resolved:
                res_version['skills'] = resolved

    return skills_serialized


def _merge_versions_by_import_uuid(entities: list) -> list:
    """One entry per agent or skill, holding every version the export uses, so one used at several nesting
    levels in different versions keeps them all."""
    merged = {}
    for entity in entities:
        kept = merged.setdefault(entity['import_uuid'], entity)
        if kept is entity:
            continue
        kept_names = {version.get('name') for version in kept['versions']}
        kept['versions'].extend(version for version in entity['versions'] if version.get('name') not in kept_names)
    return list(merged.values())


def _deduplicate_by_import_uuid(toolkits):
    res = []
    import_uuids = set()
    for toolkit in toolkits:
        tuid = toolkit['import_uuid']
        if tuid not in import_uuids:
            res.append(toolkit)
            import_uuids.add(tuid)

    return res


def _version_files_for_export(session, project_id: int, skill, version, with_file_bytes: bool) -> list:
    if not with_file_bytes:
        return list_version_manifest(session, version.id)
    try:
        contents = read_version_contents(project_id, version.id, session=session)
    except SkillFileContentMissingError as exc:
        raise SkillVersionExportMissingError(skill.name, version.name, exc.path) from exc
    except SkillFileContentUnavailableError as exc:
        raise SkillVersionExportUnavailableError(skill.name, version.name, exc.path) from exc
    return [
        {**entry, 'content_base64': base64.b64encode(content).decode('ascii')}
        for entry, content in contents
    ]


def export_application(project_id: int, user_id: int, application_ids: List[int] = None, forked: bool = False, follow_version_ids: list = None):
    # maps id/version ids to import uuid/import version uuids of already processed entities
    data_done = defaultdict(dict)
    if follow_version_ids is not None:
        follow_version_ids = set(follow_version_ids)
    else:
        follow_version_ids = None
    result = _export_application_main(project_id, user_id, application_ids, forked, data_done, follow_version_ids)

    if not result.get('ok'):
        return result

    for app in result['applications']:
        if app['id'] in application_ids:
            app['original_exported'] = True
        else:
            app['original_exported'] = False

    return _add_fork_pipelines(_post_export(
        project_id-project_id,
        result=result,
        data_done=data_done,
        forked=forked
    ), data_done)


def _post_export(project_id: int, result: dict, data_done: dict, forked: bool = False):
    for entities_type in ('applications', 'toolkits'):
        for ent in result.get(entities_type, []):
            if 'original_exported' not in ent:
                ent['original_exported'] = False

    # substitute all ids in toolkits with refs by import_uuid/import_version_uuid
    result['toolkits'] = _deduplicate_by_import_uuid(result['toolkits'])
    for tool in result['toolkits']:
        tool_type = tool['type']
        tool_name = tool['name']
        if tool_type in ('application',):
            entity_id = f'{tool_type}_id'
            entity_version_id = f'{tool_type}_version_id'
            try:
                tool['settings']['import_uuid'] = data_done[entity_id][tool['settings'].pop(entity_id)]
                if entity_version_id in tool['settings']:
                    tool['settings']['import_version_uuid'] = data_done[entity_version_id][tool['settings'].pop(entity_version_id)]
            except KeyError:
                return {
                    'ok': False,
                    'msg': (
                        f'Tool error: {tool_name=} '
                        f'references to invalid/missing {tool_type} or version'
                    )
                }

    if result.get('applications'):
        result['applications'] = _merge_versions_by_import_uuid(result['applications'])
    if result.get('skills'):
        result['skills'] = _merge_versions_by_import_uuid(result['skills'])

    result['_metadata'] = {'version': 2}
    if warnings := result.pop('warnings', None):
        result['_metadata']['warnings'] = warnings

    return result


def _export_toolkits_main(project_id: int, user_id: int, toolkit_ids: List[int], forked: bool,  data_done: dict):
    with db.get_session(project_id) as session:
        toolkits = session.query(
            EliteATool
        ).filter(
            EliteATool.id.in_(toolkit_ids),
        ).all()

        toolkit_db_ids = {app.id for app in toolkits}
        for toolkit_id in toolkit_ids:
            if toolkit_id not in toolkit_db_ids:
                if data_done:
                    log.error(f'Tool error: no toolkit found by {project_id=} {toolkit_id=}')
                else:
                    return {
                        'ok': False,
                        'msg': f'No toolkit found: {project_id=} {toolkit_id=}'
                    }

        result_model = ToolExportDetails if not forked else ToolForkDetails
        toolkits_serialized = []
        for toolkit in toolkits:
            td = toolkit.to_json()
            td['project_id'] = project_id
            td['user_id'] = user_id
            toolkits_serialized.append(td)
        result_pd = [result_model.model_validate(toolkit) for toolkit in toolkits_serialized]
        for r in result_pd:
            if forked:
                r.owner_id = project_id
            r.fix_name(project_id)
        result = []
        for r in result_pd:
            toolkit_dict = r.model_dump(mode='json')
            # Extract selected_tools to top-level before filtering
            if 'settings' in toolkit_dict and toolkit_dict['settings'].get('selected_tools'):
                toolkit_dict['selected_tools'] = toolkit_dict['settings']['selected_tools']
            # Sanitize and filter settings for export
            if 'settings' in toolkit_dict:
                toolkit_dict['settings'] = _filter_internal_keys(
                    _sanitize_mcp_headers(
                        _sanitize_pgvector_configuration(toolkit_dict['settings'])
                    )
                )
            if 'meta' in toolkit_dict:
                toolkit_dict['meta'] = drop_index_schedules(toolkit_dict['meta'])
            result.append(toolkit_dict)

    try:
        res = _export_compound_application_tools(
            res={
                'ok': True,
                'toolkits': result
            },
            project_id=project_id,
            user_id=user_id,
            forked=forked,
            data_done=data_done
        )
    except Exception as ex:
        res = {'ok': False, 'msg': f"Tool error. {ex}"}

    return res


def export_toolkits(project_id: int, user_id: int, toolkit_ids: List[int] = None, forked: bool = False):
    data_done = defaultdict(dict)
    result = _export_toolkits_main(project_id, user_id, toolkit_ids, forked, data_done)

    if not result.get('ok'):
        return result

    for toolkit in result['toolkits']:
        if toolkit['id'] in toolkit_ids:
            toolkit['original_exported'] = True
        else:
            toolkit['original_exported'] = False

    return _post_export(
        project_id-project_id,
        result=result,
        data_done=data_done,
        forked=forked
    )



def generate_repeatable_uuid(prefix: str, values: dict, suffix: str):
    """Id an exported toolkit by its settings; the order in which its tools were selected does not matter."""
    if isinstance(values.get('selected_tools'), list):
        values = {**values, 'selected_tools': sorted(values['selected_tools'], key=str)}
    hash_ = hash((prefix, json.dumps(values, sort_keys=True, default=str), suffix))
    return str(uuid.UUID(int=abs(hash_)))


# ============================================================================
# MD Format Export/Import Functions
# ============================================================================

# Fields to exclude from settings (internal/confusing for users)
# configuration_uuid and configuration_project_id are internal refs to source project's config
# selected_tools is extracted to top-level 'tools' field for cleaner MD format
SETTINGS_EXCLUDE_KEYS = {'configuration_uuid', 'configuration_project_id', 'import_uuid', 'available_tools', 'selected_tools'}


def _sanitize_pgvector_configuration(settings: dict) -> dict:
    """
    Sanitize pgvector_configuration in settings for export.

    pgvector_configuration is project-level and every project has its own.
    When exporting:
    - private should always be False to allow import into any project
    - connection_string must be removed as it contains database credentials
    - Only keep non-sensitive metadata (elitea_title, configuration_type)
    """
    if not isinstance(settings, dict):
        return settings

    result = dict(settings)
    if 'pgvector_configuration' in result and isinstance(result['pgvector_configuration'], dict):
        # Copy and sanitize - only keep safe fields
        original = result['pgvector_configuration']
        result['pgvector_configuration'] = {
            'private': False,  # Always False for export portability
            'elitea_title': original.get('elitea_title', ''),
            'configuration_type': original.get('configuration_type', 'pgvector'),
        }
        # Remove connection_string and any other sensitive fields

    return result


def _sanitize_mcp_headers(settings: dict) -> dict:
    """
    Sanitize MCP headers in settings for export to prevent credential leakage.
    
    Removes or masks sensitive header values that could contain authentication
    tokens, API keys, cookies, or other credentials.
    
    Args:
        settings: The settings dictionary to sanitize
        
    Returns:
        Sanitized settings with sensitive headers masked or removed
    """
    if not isinstance(settings, dict):
        return settings
        
    # Sensitive header patterns (case-insensitive)
    SENSITIVE_HEADER_PATTERNS = {
        'authorization',    # Authorization: Bearer token
        'cookie',           # Cookie: session data
        'x-api-key',        # API key headers
        'api-key',
        'apikey',
        'x-auth-token',     # Auth token headers
        'auth-token',
        'x-access-token',
        'access-token',
    }
    
    # Headers containing these substrings are considered sensitive
    SENSITIVE_SUBSTRINGS = {
        'token',
        'key', 
        'secret',
        'password',
        'auth',
        'credential',
    }
    
    result = dict(settings)
    
    # Check if this is an MCP toolkit with headers
    if 'headers' in result and isinstance(result['headers'], dict):
        sanitized_headers = {}
        
        for header_name, header_value in result['headers'].items():
            if not header_name or not isinstance(header_name, str):
                continue
                
            header_name_lower = header_name.lower()
            is_sensitive = False
            
            # Check exact matches
            if header_name_lower in SENSITIVE_HEADER_PATTERNS:
                is_sensitive = True
            # Check substring matches
            elif any(substring in header_name_lower for substring in SENSITIVE_SUBSTRINGS):
                is_sensitive = True
                
            if is_sensitive:
                # Mask the value instead of removing entirely to preserve structure
                sanitized_headers[header_name] = "***MASKED***"
                log.debug(f"Masked sensitive MCP header during export: {header_name}")
            else:
                sanitized_headers[header_name] = header_value
                
        result['headers'] = sanitized_headers
        
    return result


def _filter_internal_keys(obj: Any, exclude_keys: set = None) -> Any:
    """
    Recursively filter out internal keys from a dictionary or list.

    Args:
        obj: The object to filter (dict, list, or primitive)
        exclude_keys: Set of keys to exclude at any nesting level

    Returns:
        Filtered object with internal keys removed
    """
    if exclude_keys is None:
        exclude_keys = SETTINGS_EXCLUDE_KEYS

    if isinstance(obj, dict):
        return {
            k: _filter_internal_keys(v, exclude_keys)
            for k, v in obj.items()
            if k not in exclude_keys
        }
    elif isinstance(obj, list):
        return [_filter_internal_keys(item, exclude_keys) for item in obj]
    else:
        return obj


def _extract_toolkits_for_md(tools: list, toolkits: list) -> list:
    """
    Extract toolkit configurations for MD export.

    Note: In JSON export, version.tools only contains {import_uuid: ...} references.
    Full toolkit details are in the separate 'toolkits' array.
    We need to look up full details by import_uuid.

    Output format uses cleaner field names:
    - 'toolkit' instead of 'toolkit_name'
    - 'tools' instead of 'selected_tools'
    """
    toolkit_configs = []

    # Build map of import_uuid -> full toolkit details
    toolkit_map = {tk.get('import_uuid'): tk for tk in toolkits if tk.get('import_uuid')}

    for tool in tools:
        # Get import_uuid from the tool reference
        import_uuid = tool.get('import_uuid')

        if not import_uuid:
            continue

        # Look up full toolkit details
        full_toolkit = toolkit_map.get(import_uuid, {})
        tool_type = full_toolkit.get('type')

        # Skip application-type tools (they're exported as separate files)
        if tool_type == 'application':
            continue

        config = {
            'toolkit': full_toolkit.get('name', ''),
            'type': tool_type,
        }

        # Include meta if present (preserves MCP flag and other metadata)
        meta = full_toolkit.get('meta')
        if meta:
            config['meta'] = meta

        # Include settings if present, filtering out internal fields and sanitizing pgvector/MCP
        settings = full_toolkit.get('settings')
        if settings:
            sanitized_settings = _sanitize_mcp_headers(_sanitize_pgvector_configuration(settings))
            filtered_settings = _filter_internal_keys(sanitized_settings)
            if filtered_settings:
                config['settings'] = filtered_settings

        # Include tools (selected_tools) - check both top-level and inside settings
        selected_tools = full_toolkit.get('selected_tools') or (settings.get('selected_tools') if settings else None)
        if selected_tools:
            config['tools'] = selected_tools

        toolkit_configs.append(config)

    return toolkit_configs


def _extract_toolkits_for_md_pipeline(tools: list, toolkits: list) -> list:
    """
    Extract toolkit configurations for pipeline MD export.

    Unlike agents, pipelines need to include application-type tools (nested agents)
    as references so they can be linked during import.

    Output format:
    - Regular toolkits: full config with 'toolkit', 'type', 'settings', 'tools'
    - Application toolkits: reference with 'toolkit', 'type': 'application', 'import_uuid'
    """
    toolkit_configs = []

    # Build map of import_uuid -> full toolkit details
    toolkit_map = {tk.get('import_uuid'): tk for tk in toolkits if tk.get('import_uuid')}

    for tool in tools:
        # Get import_uuid from the tool reference
        import_uuid = tool.get('import_uuid')

        if not import_uuid:
            continue

        # Look up full toolkit details
        full_toolkit = toolkit_map.get(import_uuid, {})
        tool_type = full_toolkit.get('type')

        # Skip application-type tools (they're already in nested_agents section)
        if tool_type == 'application':
            continue

        config = {
            'toolkit': full_toolkit.get('name', ''),
            'type': tool_type,
        }

        # Include meta if present (preserves MCP flag and other metadata)
        meta = full_toolkit.get('meta')
        if meta:
            config['meta'] = meta

        # Include settings if present, filtering out internal fields and sanitizing pgvector/MCP
        settings = full_toolkit.get('settings')
        if settings:
            sanitized_settings = _sanitize_mcp_headers(_sanitize_pgvector_configuration(settings))
            filtered_settings = _filter_internal_keys(sanitized_settings)
            if filtered_settings:
                config['settings'] = filtered_settings

        # Include tools (selected_tools) - check both top-level and inside settings
        selected_tools = full_toolkit.get('selected_tools') or (settings.get('selected_tools') if settings else None)
        if selected_tools:
            config['tools'] = selected_tools

        toolkit_configs.append(config)

    return toolkit_configs


def _extract_nested_agents_pipelines(tools: list, toolkits: list, instructions: str = None,
                                      applications: list = None, version_map: dict = None) -> tuple:
    """
    Extract nested agents and pipelines from application-type tools and pipeline nodes.

    Args:
        tools: List of tool references from version
        toolkits: List of full toolkit configurations
        instructions: Pipeline instructions YAML string (optional, for pipeline nodes)
        applications: List of exported applications (optional, for name lookup)
        version_map: Dict mapping import_version_uuid -> version_name (for version-aware refs)

    Returns:
        Tuple of (nested_agents, nested_pipelines) lists
    """
    nested_agents = []
    nested_pipelines = []
    seen_refs = set()  # Track (name, version) tuples to avoid duplicates

    # Build map of import_uuid -> full toolkit details
    toolkit_map = {tk.get('import_uuid'): tk for tk in toolkits if tk.get('import_uuid')}

    # Build map of application_id -> name from exported applications
    app_id_to_name = {}
    if applications:
        for app in applications:
            app_id = app.get('id')
            app_name = app.get('name')
            if app_id and app_name:
                app_id_to_name[app_id] = app_name

    # Extract from tools array (existing behavior)
    for tool in tools:
        import_uuid = tool.get('import_uuid')
        if not import_uuid:
            continue

        full_toolkit = toolkit_map.get(import_uuid, {})
        tool_type = full_toolkit.get('type')

        # Only process application-type tools (nested agents/pipelines)
        if tool_type != 'application':
            continue

        toolkit_name = full_toolkit.get('name', '')
        if not toolkit_name:
            continue

        # Get version from toolkit settings -> import_version_uuid -> version_name lookup
        import_version_uuid = full_toolkit.get('settings', {}).get('import_version_uuid')
        version_name = version_map.get(import_version_uuid) if version_map and import_version_uuid else None

        # Use (name, version) as unique key to allow same agent with different versions
        ref_key = (toolkit_name, version_name)
        if ref_key not in seen_refs:
            seen_refs.add(ref_key)
            # Create reference entry with toolkit name and version
            entry = {'name': toolkit_name}
            if version_name and version_name != 'base':
                entry['version'] = version_name
            nested_agents.append(entry)

    # Extract from pipeline instructions YAML nodes (for subgraph/pipeline type nodes)
    if instructions:
        try:
            instructions_yaml = yaml.safe_load(instructions)
            if isinstance(instructions_yaml, dict):
                nodes = instructions_yaml.get('nodes', [])
                for node in nodes:
                    node_type = node.get('type', '')
                    # Check for pipeline/subgraph/agent node types that reference other applications
                    if node_type in ('pipeline', 'subgraph', 'agent'):
                        # The 'tool' field contains the name of the referenced agent/pipeline
                        tool_name = node.get('tool', '')
                        # Check if this agent name already exists with any version
                        # (tools array entries have version info, instruction nodes don't)
                        already_seen = tool_name and any(name == tool_name for name, _ in seen_refs)
                        if tool_name and not already_seen:
                            ref_key = (tool_name, None)
                            seen_refs.add(ref_key)
                            entry = {'name': tool_name}
                            nested_agents.append(entry)
        except (yaml.YAMLError, AttributeError, TypeError):
            # If instructions aren't valid YAML, skip node extraction
            pass

    return nested_agents, nested_pipelines


def _build_version_map(applications: list) -> dict:
    """
    Build a map of import_version_uuid -> version_name from exported applications.

    Args:
        applications: List of exported application dicts

    Returns:
        Dict mapping import_version_uuid to version name
    """
    version_map = {}
    for app in applications:
        for ver in app.get('versions', []):
            ivu = ver.get('import_version_uuid')
            vname = ver.get('name')
            if ivu and vname:
                version_map[ivu] = vname
    return version_map


def _extract_skills_for_md(version: dict, skills: list) -> list:
    """Extract attached-skill blocks for an agent version's MD frontmatter.

    The JSON export stores per-version skill refs as ``[{import_uuid,
    version_name}]`` and the full skill content in the separate top-level
    ``skills`` list. For MD (a self-contained, human-editable file) we embed
    enough to recreate each skill: ``name``, ``description``, ``version`` (the
    attached version name) and ``instructions`` (that version's body).

    Returns an empty list when the version has no attached skills (keeps the
    frontmatter unchanged for skill-less agents — backward compatible).
    """
    refs = version.get('skills') or []
    if not refs:
        return []

    skills_by_uuid = {s.get('import_uuid'): s for s in (skills or []) if s.get('import_uuid')}

    out = []
    for ref in refs:
        full_skill = skills_by_uuid.get(ref.get('import_uuid'))
        if not full_skill:
            # Ref points to a skill not present in the exported skills list;
            # skip its MD block (no-fallback principle) and log for visibility.
            log.warning(
                "Skill export: attached skill (import_uuid=%s) not found among "
                "exported skills; skipping its MD block",
                ref.get('import_uuid'),
            )
            continue
        version_name = ref.get('version_name') or 'base'
        skill_versions = full_skill.get('versions') or []
        skill_version = next(
            (v for v in skill_versions if v.get('name') == version_name),
            None,
        )
        if skill_version is None:
            # Attached version no longer present among exported versions. Skip
            # the skill's MD block rather than embedding a WRONG version
            # (no-fallback principle); log for visibility.
            log.warning(
                "Skill export: attached version '%s' not found for skill '%s' "
                "(import_uuid=%s); skipping its MD block",
                version_name, full_skill.get('name', ''), ref.get('import_uuid'),
            )
            continue

        block = {
            'name': full_skill.get('name', ''),
            'description': full_skill.get('description', ''),
            'version': version_name,
            'instructions': skill_version.get('instructions', ''),
        }
        frontmatter = build_embedded_skill_frontmatter(skill_version)
        if frontmatter:
            block['frontmatter'] = frontmatter
        if skill_version.get('files'):
            block['files_folder'] = skill_version['files_folder']
            block['files'] = [
                {key: value for key, value in entry.items() if key != 'content_base64'}
                for entry in skill_version['files']
            ]
        out.append(block)

    return out


def _application_to_md(app: dict, toolkits: list, applications: list = None, version: dict = None,
                       skills: list = None) -> str:
    """
    Convert application dictionary to Markdown format.

    Args:
        app: Application data with versions
        toolkits: List of toolkit configurations
        applications: List of all exported applications (for version_map building)
        version: Specific version to export (if None, exports first version)
        skills: List of exported skill entities (for resolving per-version
            attached-skill refs into embedded frontmatter blocks)

    Returns:
        Markdown string with YAML frontmatter
    """
    if not app.get('versions'):
        raise ValueError(f"Application {app.get('name')} has no versions")

    # Use provided version or fall back to first version
    if version is None:
        version = app['versions'][0]

    version_name = version.get('name', 'base')
    raw_agent_type = version.get('agent_type', 'react')
    agent_type = 'agent' if raw_agent_type == 'openai' else raw_agent_type

    # Build frontmatter structure
    frontmatter = {
        'name': app.get('name', ''),
        'description': app.get('description', ''),
    }

    # Include version name if not 'base'
    if version_name and version_name != 'base':
        frontmatter['version'] = version_name

    # LLM Settings
    llm_settings = version.get('llm_settings', {})
    if llm_settings.get('model_name'):
        frontmatter['model'] = llm_settings['model_name']
    if llm_settings.get('temperature') is not None:
        frontmatter['temperature'] = llm_settings['temperature']
    if llm_settings.get('max_tokens'):
        frontmatter['max_tokens'] = llm_settings['max_tokens']
    if llm_settings.get('top_p') is not None:
        frontmatter['top_p'] = llm_settings['top_p']

    # Agent configuration
    frontmatter['agent_type'] = agent_type

    meta = version.get('meta', {})
    if meta.get('step_limit'):
        frontmatter['step_limit'] = meta['step_limit']
    # Export internal tools (pyodide, data_analysis, planner, swarm, etc.)
    if meta.get('internal_tools'):
        frontmatter['internal_tools'] = meta['internal_tools']
    if meta.get('ignore_project_context') is not None:
        frontmatter['ignore_project_context'] = meta['ignore_project_context']
    if is_discovery_off(meta):
        frontmatter[DISCOVERY_OFF_KEY] = True

    # Add welcome message and conversation starters to markdown export
    welcome_message = version.get('welcome_message', '')
    if welcome_message:
        frontmatter['welcome_message'] = welcome_message

    conversation_starters = version.get('conversation_starters', [])
    if conversation_starters and isinstance(conversation_starters, list) and len(conversation_starters) > 0:
        frontmatter['conversation_starters'] = conversation_starters

    notes = version.get('notes')
    if notes:
        frontmatter['notes'] = notes

    # Build version_map for nested agent version lookups
    version_map = _build_version_map(applications) if applications else {}

    # Extract nested agents/pipelines from tools array AND pipeline instructions nodes
    tools = version.get('tools', [])
    # For pipelines, also extract from instructions YAML nodes (subgraph/pipeline type nodes)
    instructions_raw = version.get('instructions', '') if agent_type == 'pipeline' else None
    nested_agents, nested_pipelines = _extract_nested_agents_pipelines(
        tools, toolkits, instructions_raw, applications, version_map
    )
    if nested_agents:
        frontmatter['nested_agents'] = nested_agents
    if nested_pipelines:
        frontmatter['nested_pipelines'] = nested_pipelines

    # Handle pipelines vs agents
    if agent_type == 'pipeline':
        # For pipelines, parse instructions YAML and move to frontmatter
        instructions_raw = version.get('instructions', '')
        try:
            if instructions_raw:
                instructions_yaml = yaml.safe_load(instructions_raw)
                if isinstance(instructions_yaml, dict):
                    # Filter internal keys from all pipeline fields
                    if instructions_yaml.get('state'):
                        frontmatter['state'] = _filter_internal_keys(instructions_yaml['state'])
                    if instructions_yaml.get('entry_point'):
                        frontmatter['entry_point'] = instructions_yaml['entry_point']
                    # Export interrupt configurations
                    if instructions_yaml.get('interrupt_after'):
                        frontmatter['interrupt_after'] = instructions_yaml['interrupt_after']
                    if instructions_yaml.get('interrupt_before'):
                        frontmatter['interrupt_before'] = instructions_yaml['interrupt_before']
                    if instructions_yaml.get('nodes'):
                        frontmatter['nodes'] = _filter_internal_keys(instructions_yaml['nodes'])
        except yaml.YAMLError:
            # If instructions aren't valid YAML, include as-is in body
            pass

        # Extract toolkits with full configuration (same as agents)
        tools = version.get('tools', [])
        if tools:
            toolkit_list = _extract_toolkits_for_md_pipeline(tools, toolkits)
            if toolkit_list:
                frontmatter['toolkits'] = toolkit_list

        # Export pipeline_settings (visual flow graph: node positions, edges, orientation)
        pipeline_settings = version.get('pipeline_settings')
        if pipeline_settings:
            frontmatter['pipeline_settings'] = strip_trigger_secrets(pipeline_settings)

        # Pipeline has no body - all config is in frontmatter
        body = ''
    else:
        # For agents, instructions become the body
        body = version.get('instructions', '')

        # Extract toolkits with full configuration
        tools = version.get('tools', [])
        if tools:
            toolkit_list = _extract_toolkits_for_md(tools, toolkits)
            if toolkit_list:
                frontmatter['toolkits'] = toolkit_list

    # Add variables if present
    variables = version.get('variables', [])
    if variables:
        frontmatter['variables'] = variables

    # Add tags if present
    tags = version.get('tags', [])
    if tags:
        frontmatter['tags'] = [
            t.get('name') if isinstance(t, dict) else t.name
            for t in tags
            if (t.get('name') if isinstance(t, dict) else getattr(t, 'name', None))
        ]

    # Add attached skills if present (embedded so the MD file is self-contained)
    skill_blocks = _extract_skills_for_md(version, skills)
    if skill_blocks:
        frontmatter['skills'] = skill_blocks

    # Build final MD content
    yaml_str = yaml.dump(
        frontmatter,
        default_flow_style=False,
        allow_unicode=True,
        sort_keys=False,
        width=120
    )

    return f"---\n{yaml_str}---\n\n{body}"


def assign_skill_file_folders(skills: list) -> list:
    """Give each exported skill version with files its own ``skills/<name>`` folder and return the ZIP members that
    hold the bytes; a non-base version gets ``skills/<name>.<version>``, a name clash a suffix from the skill uuid."""
    members, taken = [], set()
    for skill in skills:
        name_slug = slugify(skill.get('name', '')) or 'skill'
        for version in skill.get('versions') or []:
            if not version.get('files'):
                continue
            version_name = version.get('name') or 'base'
            folder = f'skills/{name_slug}'
            if version_name != 'base':
                folder = f"{folder}.{slugify(version_name) or 'version'}"
            if folder in taken:
                folder = f"{folder}-{(skill.get('import_uuid') or '')[:8]}"
            taken.add(folder)
            version['files_folder'] = folder
            members.extend(
                {'filename': f"{folder}/{entry['path']}", 'content': base64.b64decode(entry['content_base64'])}
                for entry in version['files']
            )
    return members


def create_zip_archive(files: List[Dict[str, str]]) -> BytesIO:
    """
    Create a ZIP archive from a list of files.

    Args:
        files: List of {'filename': str, 'content': str} dicts

    Returns:
        BytesIO buffer containing the ZIP archive
    """
    zip_buffer = BytesIO()
    with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED) as zf:
        for file_info in files:
            zf.writestr(file_info['filename'], file_info['content'])
    zip_buffer.seek(0)
    return zip_buffer


def export_application_md(
    project_id: int,
    user_id: int,
    application_ids: List[int],
    follow_version_ids: list = None
) -> Dict[str, Any]:
    """
    Export applications as Markdown format.

    Args:
        project_id: Project ID
        user_id: User ID performing the export
        application_ids: List of application IDs to export
        follow_version_ids: Optional list of specific version IDs to export

    Returns:
        Dict with:
        - ok: bool
        - files: List of {filename: str, content: str}
        - has_dependencies: bool (True if ZIP needed)
    """
    # Use existing JSON export logic to get structured data
    json_export = export_application(
        project_id=project_id,
        user_id=user_id,
        application_ids=application_ids,
        forked=False,
        follow_version_ids=follow_version_ids,
    )

    if not json_export.get('ok', True):
        return json_export

    md_files = []
    original_app_ids = set(application_ids)
    has_dependencies = False
    all_applications = json_export.get('applications', [])
    all_toolkits = json_export.get('toolkits', [])
    all_skills = json_export.get('skills', [])
    skill_file_members = assign_skill_file_folders(all_skills)

    # Convert each application version to MD (one file per version)
    for app in all_applications:
        app_name = app.get('name', '')
        is_original = app.get('id') in original_app_ids or app.get('original_exported', False)
        if not is_original:
            has_dependencies = True

        # Export each version as a separate file
        for version in app.get('versions', []):
            try:
                md_content = _application_to_md(
                    app,
                    all_toolkits,
                    applications=all_applications,
                    version=version,
                    skills=all_skills
                )

                version_name = version.get('name', 'base')
                agent_type = 'pipeline' if version.get('agent_type') == 'pipeline' else 'agent'

                # Filename includes version for non-base versions
                if version_name == 'base':
                    filename = f"{slugify(app_name)}.{agent_type}.md"
                else:
                    filename = f"{slugify(app_name)}.{slugify(version_name)}.{agent_type}.md"

                md_files.append({
                    'filename': filename,
                    'content': md_content,
                    'is_original': is_original
                })
            except Exception as e:
                log.error(f"Failed to convert application {app_name} version {version.get('name')} to MD: {e}")
                return {
                    'ok': False,
                    'msg': f"Failed to export {app_name} version {version.get('name')}: {str(e)}"
                }

    return {
        'ok': True,
        'files': md_files + skill_file_members,
        'has_dependencies': has_dependencies or bool(skill_file_members),
    }


