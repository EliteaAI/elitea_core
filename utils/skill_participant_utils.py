from collections import defaultdict
from dataclasses import dataclass
from typing import Callable, Optional

from pylon.core.tools import log
from sqlalchemy import desc
from sqlalchemy.orm import selectinload
from tools import db

from .capability_discovery_switch import is_capability_discovery_enabled
from .skill_run_utils import EMPTY_INSTRUCTIONS_ERROR, SkillRunError, SkillRunTarget, build_skill_run, \
    build_skill_run_target, load_skill_run_target, \
    resolve_skill_llm_settings, select_skill_version
from .project_skills import build_project_skill_catalog, resolve_mentioned_project_skills
from .skill_llm_override import select_llm_override
from .skill_frontmatter import argument_hint_payload, invocation_flags
from .skill_mentions import merge_mention_candidates, resolves_mentions_in_predict
from .skill_utils import SKILL_ARGUMENT_KEY, apply_recipient_skill_argument, consume_message_skills, merge_invoked_skills, \
    model_only_names, validate_message_skill_limit
from .utils import get_public_project_id
from ..models.enums.all import ParticipantTypes
from ..models.message_group import ConversationMessageGroup
from ..models.participants import Participant, ParticipantMapping
from ..models.pd.participant import ParticipantEntitySkill
from ..models.skill import Skill


SKILL_DISPATCH_KEY = '_skill_dispatch'
CHAT_SKILLS_KEY = '_chat_skills'
PROJECT_SKILLS_KEY = '_project_skills'
INVOKED_SKILLS_KEY = '_invoked_skills'
FOREIGN_SKILL_ERROR = 'A skill participant must come from this project or the public catalog'
SKILL_NOT_FOUND_ERROR = 'Skill not found'


class SkillParticipantError(ValueError):
    code = None


class SkillNotRunnableHereError(SkillParticipantError):
    """The skill's invocation keys keep it from being run by messaging it in a chat."""
    code = 'SKILL_NOT_RUNNABLE_HERE'


def is_skill_page_run(conversation) -> bool:
    """The skill page opens its Run/Test conversations with source 'skill'; those stay exempt from the keys."""
    return getattr(conversation, 'source', None) == ParticipantTypes.skill.value


def refuse_direct_run(target: SkillRunTarget, conversation=None) -> None:
    """A manual-only skill is started with ~name, a model-only one by the agent; neither by messaging it in a chat."""
    if is_skill_page_run(conversation):
        return
    if target.invocation_flags.get('disable_model_invocation'):
        raise SkillNotRunnableHereError(
            f'Skill "{target.skill_name}" can only be started by you: send ~{target.skill_name} '
            'in a message to the agent or the model in this chat.'
        )
    if target.invocation_flags.get('user_invocable') is False:
        raise SkillNotRunnableHereError(
            f'Skill "{target.skill_name}" is used by the agent on its own and cannot be run by messaging it.'
        )


@dataclass(frozen=True)
class SkillParticipantSource:
    project_id: int
    skill_id: int
    published_only: bool


def resolve_skill_participant(entity_meta, chat_project_id: int) -> SkillParticipantSource:
    meta = ParticipantEntitySkill.model_validate(entity_meta)
    public_project_id = get_public_project_id()
    if meta.project_id not in (chat_project_id, public_project_id):
        raise SkillParticipantError(FOREIGN_SKILL_ERROR)
    return SkillParticipantSource(
        project_id=meta.project_id,
        skill_id=meta.id,
        published_only=meta.project_id == public_project_id,
    )


def load_skill_participant_target(
    entity_meta, chat_project_id: int, version_id: Optional[int],
) -> tuple[SkillParticipantSource, SkillRunTarget]:
    source = resolve_skill_participant(entity_meta, chat_project_id)
    try:
        target = load_skill_run_target(source.project_id, source.skill_id, version_id, source.published_only)
    except SkillRunError as e:
        raise SkillParticipantError(e.message) from e
    return source, target


def pinned_skill_version_id(session, participant, conversation_id: int, chat_project_id: int,
                            requested_version_id: Optional[int]) -> int:
    if requested_version_id is None:
        mapping = session.query(ParticipantMapping.entity_settings).where(
            ParticipantMapping.participant_id == participant.id,
            ParticipantMapping.conversation_id == conversation_id,
        ).first()
        requested_version_id = ((mapping.entity_settings if mapping else None) or {}).get('version_id')
    _, target = load_skill_participant_target(participant.entity_meta, chat_project_id, requested_version_id)
    return target.version_id


def validate_skill_participants(participants, chat_project_id: int) -> None:
    for participant in participants:
        if participant.entity_name == ParticipantTypes.skill:
            load_skill_participant_target(
                participant.entity_meta, chat_project_id, participant.entity_settings.get('version_id'),
            )


def load_skill_participant_details(entity_meta) -> dict:
    meta = ParticipantEntitySkill.model_validate(entity_meta)
    with db.with_project_schema_session(meta.project_id) as session:
        skill = session.query(Skill).filter(Skill.id == meta.id).first()
        if skill is None:
            raise SkillParticipantError(SKILL_NOT_FOUND_ERROR)
        default_version = skill.get_default_version()
        return {
            'name': skill.name,
            'icon_meta': ((default_version.meta or {}) if default_version else {}).get('icon_meta') or {},
        }


def find_previous_thread_id(session, msg_group) -> Optional[str]:
    answer_before_this_turn = session.query(ConversationMessageGroup).where(
        ConversationMessageGroup.author_participant_id == msg_group.sent_to_id,
        ConversationMessageGroup.conversation_id == msg_group.conversation_id,
    ).order_by(desc(ConversationMessageGroup.created_at)).offset(1).first()
    return (answer_before_this_turn.meta or {}).get('thread_id') if answer_before_this_turn else None


def load_pinned_skill_target(
    entity_meta, chat_project_id: int, version_id: Optional[int],
) -> tuple[SkillParticipantSource, SkillRunTarget]:
    try:
        return load_skill_participant_target(entity_meta, chat_project_id, version_id)
    except SkillParticipantError as e:
        if version_id is None or str(e) in (FOREIGN_SKILL_ERROR, SKILL_NOT_FOUND_ERROR, EMPTY_INSTRUCTIONS_ERROR):
            raise
        raise SkillParticipantError(
            unavailable_version_error(f'#{version_id}')
        ) from e


def build_skill_participant_payload(session, msg_group, predict_payload, entity_settings: dict) -> dict:
    chat_project_id = predict_payload.project_id
    source, target = load_pinned_skill_target(
        msg_group.sent_to.entity_meta, chat_project_id, entity_settings.get('version_id'),
    )
    refuse_direct_run(target, getattr(msg_group, 'conversation', None))
    try:
        run = build_skill_run(
            caller_project_id=chat_project_id,
            skill_project_id=source.project_id,
            target=target,
            user_input=None,
            llm_override=select_llm_override(entity_settings, predict_payload),
        )
    except SkillRunError as e:
        raise SkillParticipantError(e.message) from e

    chat_owned_keys = ('stream_id', 'message_id', 'user_input', 'chat_history')
    payload = {key: value for key, value in run.data.items() if key not in chat_owned_keys}
    payload['entity_name'] = target.skill_name
    payload['thread_id'] = find_previous_thread_id(session, msg_group)
    payload['_routing_projection'] = {'instructions': target.instructions}
    payload[SKILL_DISPATCH_KEY] = {
        'usage_entity': run.usage_entity,
        'applied_skills': run.applied_skills,
        'sid_project_id': chat_project_id,
        'start_event_content': run.meta(),
    }
    return payload


def pop_skill_dispatch(payload: dict, start_event_content: dict) -> tuple[dict, dict]:
    dispatch = payload.pop(SKILL_DISPATCH_KEY, None)
    if not dispatch:
        return {}, start_event_content
    rpc_kwargs = {key: dispatch[key] for key in ('usage_entity', 'applied_skills', 'sid_project_id')}
    rpc_kwargs['skill_argument'] = payload.pop(SKILL_ARGUMENT_KEY, None)
    return rpc_kwargs, {**start_event_content, **dispatch['start_event_content']}


def record_skill_run(session, response_msg, start_event_content: dict) -> None:
    skill_run = start_event_content.get('skill_run')
    if skill_run is None:
        return
    response_msg.meta = {**(response_msg.meta or {}), 'skill_run': skill_run}
    session.commit()


def resolve_skill_attachment_llm_settings(
    session, conversation_id: int, participant, chat_project_id: int,
) -> Optional[dict]:
    mapping = session.query(ParticipantMapping.entity_settings).where(
        ParticipantMapping.participant_id == participant.id,
        ParticipantMapping.conversation_id == conversation_id,
    ).first()
    entity_settings = (mapping.entity_settings if mapping else None) or {}
    try:
        _, target = load_skill_participant_target(
            participant.entity_meta, chat_project_id, entity_settings.get('version_id'),
        )
        llm_settings, _ = resolve_skill_llm_settings(
            chat_project_id, target.run_settings.get('llm_settings'), entity_settings.get('llm_settings'),
        )
    except (SkillParticipantError, SkillRunError):
        return None
    return llm_settings


def unavailable_version_error(version_name) -> str:
    return (
        f"Skill version {version_name} is no longer available. "
        "Choose another version or remove the participant."
    )


def skill_icon_meta(version) -> dict:
    return ((version.meta or {}) if version else {}).get('icon_meta') or {}


def describe_pinned_version(skill, version_id: Optional[int], published_only: bool) -> dict:
    try:
        version = select_skill_version(skill, version_id, published_only)
    except SkillRunError:
        return {'name': skill.name, 'icon_meta': skill_icon_meta(skill.get_default_version()),
                'version_name': None, 'is_available': False}
    return {
        'name': skill.name,
        'icon_meta': skill_icon_meta(version),
        'version_name': version.name,
        'is_available': bool((version.instructions or '').strip()),
        **invocation_flags(version.meta),
        **argument_hint_payload(version.meta),
    }


def describe_skill_participants(participants: list, chat_project_id: int) -> dict:
    public_project_id = get_public_project_id()
    details = {participant['id']: {'is_available': False, 'version_name': None} for participant in participants}
    by_owner = defaultdict(list)
    for participant in participants:
        owner_id = (participant.get('entity_meta') or {}).get('project_id')
        if owner_id in (chat_project_id, public_project_id):
            by_owner[owner_id].append(participant)

    for owner_id, owned in by_owner.items():
        skill_ids = {participant['entity_meta']['id'] for participant in owned}
        with db.with_project_schema_session(owner_id) as session:
            skills = {
                skill.id: skill for skill in session.query(Skill).options(
                    selectinload(Skill.versions)
                ).filter(Skill.id.in_(skill_ids)).all()
            }
            for participant in owned:
                skill = skills.get(participant['entity_meta']['id'])
                if skill is not None:
                    details[participant['id']] = describe_pinned_version(
                        skill,
                        (participant.get('entity_settings') or {}).get('version_id'),
                        published_only=owner_id == public_project_id,
                    )
    return details


def mention_candidate(target: SkillRunTarget, skill_project_id: int) -> dict:
    candidate = {
        'skill_id': target.skill_id,
        'skill_version_id': target.version_id,
        'skill_project_id': skill_project_id,
        'name': target.skill_name,
        'description': target.description,
        'version_name': target.version_name,
        'icon_meta': target.icon_meta,
        'instructions': target.instructions,
        **target.invocation_flags,
    }
    if target.files:
        candidate['files'] = list(target.files)
    return candidate


def mention_blocks(*texts) -> list:
    """Every text (a string or a list of content blocks) as one list of text blocks, so one scan covers them all."""
    blocks = []
    for text in texts:
        if isinstance(text, str):
            blocks.append({'type': 'text', 'text': text})
        elif isinstance(text, list):
            blocks.extend(block for block in text if isinstance(block, dict))
    return blocks


def has_skill_mention(user_input) -> bool:
    if isinstance(user_input, str):
        return '~' in user_input
    if isinstance(user_input, list):
        return any(
            isinstance(block, dict) and '~' in (block.get('text') or '')
            for block in user_input
        )
    return False


def participant_skill_mention_candidates(session, conversation_id: int, sent_to_id: int, chat_project_id: int) -> list:
    rows = session.query(Participant, ParticipantMapping.entity_settings).join(
        ParticipantMapping, ParticipantMapping.participant_id == Participant.id,
    ).filter(
        ParticipantMapping.conversation_id == conversation_id,
        Participant.entity_name == ParticipantTypes.skill.value,
    ).order_by(Participant.id).all()
    pins_by_owner = defaultdict(dict)
    for participant, entity_settings in rows:
        if participant.id == sent_to_id:
            continue
        try:
            source = resolve_skill_participant(participant.entity_meta, chat_project_id)
        except SkillParticipantError as e:
            log.debug('[Skills] Chat skill participant %s skipped: %s', participant.id, e)
            continue
        owner = (source.project_id, source.published_only)
        pins_by_owner[owner][participant.id] = (source.skill_id, (entity_settings or {}).get('version_id'))
    candidates = {}
    for (owner_id, published_only), pins in pins_by_owner.items():
        candidates.update(owner_skill_candidates(owner_id, published_only, pins))
    return [candidates[participant.id] for participant, _ in rows if participant.id in candidates]


def owner_skill_candidates(owner_id: int, published_only: bool, pins: dict) -> dict:
    skill_ids = {skill_id for skill_id, _ in pins.values()}
    candidates = {}
    with db.with_project_schema_session(owner_id) as session:
        skills = {
            skill.id: skill for skill in session.query(Skill).options(
                selectinload(Skill.versions)
            ).filter(Skill.id.in_(skill_ids)).all()
        }
        for participant_id, (skill_id, version_id) in pins.items():
            try:
                target = build_skill_run_target(skills.get(skill_id), version_id, published_only)
            except SkillRunError as e:
                log.debug('[Skills] Chat skill participant %s skipped: %s', participant_id, e.message)
                continue
            candidates[participant_id] = mention_candidate(target, owner_id)
    return candidates


def collect_project_skill_candidates(recipient, sender_id, conversation, user_input, agent_skills: list,
                                     participant_candidates: list, chat_project_id: int,
                                     strict_mentions: bool = False) -> list:
    if recipient.entity_name == ParticipantTypes.skill or not is_capability_discovery_enabled(chat_project_id):
        return []
    catalog = build_project_skill_catalog(chat_project_id, sender_id, conversation)
    if not catalog or not has_skill_mention(user_input):
        return catalog
    known_names = {skill.get('name') for skill in agent_skills} | {candidate.get('name') for candidate in participant_candidates}
    hidden_names = model_only_names(merge_mention_candidates(agent_skills, participant_candidates, catalog))
    mentioned = resolve_mentioned_project_skills(
        user_input, known_names, catalog, chat_project_id, strict=strict_mentions, hidden_names=hidden_names,
    )
    loaded = {(skill['skill_project_id'], skill['skill_id']): skill for skill in mentioned}
    return [loaded.get((entry['skill_project_id'], entry['skill_id']), entry) for entry in catalog]


def apply_participant_skill_mentions(session, msg_group, result: dict, chat_project_id: int,
                                     strict_mentions: bool = False, mention_source=None) -> None:
    participant = msg_group.sent_to
    is_dummy = participant.entity_name == ParticipantTypes.dummy
    if not (is_dummy or resolves_mentions_in_predict(participant.entity_name, result.get('version_details'))):
        return
    candidates = participant_skill_mention_candidates(
        session, msg_group.conversation_id, msg_group.sent_to_id, chat_project_id,
    )
    agent_skills = (result.get('version_details') or {}).get('skills') or []
    project_skills = collect_project_skill_candidates(
        participant, (msg_group.author_participant.entity_meta or {}).get('id'), msg_group.conversation,
        mention_blocks(mention_source, result.get('user_input')), agent_skills, candidates, chat_project_id,
        strict_mentions and mention_source is None,
    )
    if candidates:
        result[CHAT_SKILLS_KEY] = candidates
    if project_skills:
        result[PROJECT_SKILLS_KEY] = project_skills
    resumed_skills = []
    if mention_source is not None:
        # A resume (approve, reject, edit, continue) sends its decision as the text; the skills the user
        # started with ~name in the message being resumed stay active alongside any the decision names.
        _, resumed_skills = consume_message_skills(
            mention_source, merge_mention_candidates([] if is_dummy else agent_skills, candidates, project_skills),
        )
    if participant.entity_name == ParticipantTypes.skill:
        apply_recipient_skill_argument(result, mention_source, [c.get('name') for c in [*candidates, *project_skills]])
    if not has_skill_mention(result.get('user_input')):
        if resumed_skills:
            result[INVOKED_SKILLS_KEY] = resumed_skills
        return
    if not is_dummy:
        validate_message_skill_limit(result['user_input'], merge_mention_candidates(agent_skills, candidates, project_skills))
        if resumed_skills:
            result[INVOKED_SKILLS_KEY] = resumed_skills
    elif candidates or project_skills:
        result['user_input'], message_skills = consume_message_skills(
            result['user_input'], merge_mention_candidates([], candidates, project_skills),
        )
        result[INVOKED_SKILLS_KEY] = merge_invoked_skills(message_skills, resumed_skills)


def validate_turn_skill_limit(
    session, conversation_id: int, participant, user_input, chat_project_id: int,
    load_version_details: Callable[[], Optional[dict]], conversation=None, sender_id=None,
) -> None:
    if participant is None or not has_skill_mention(user_input):
        return
    version_details = load_version_details()
    is_dummy = participant.entity_name == ParticipantTypes.dummy
    if not (is_dummy or resolves_mentions_in_predict(participant.entity_name, version_details)):
        return
    candidates = participant_skill_mention_candidates(session, conversation_id, participant.id, chat_project_id)
    agent_skills = (version_details or {}).get('skills') or []
    project_skills = [] if conversation is None else collect_project_skill_candidates(
        participant, sender_id, conversation, user_input, agent_skills, candidates, chat_project_id,
    )
    validate_message_skill_limit(user_input, merge_mention_candidates(agent_skills, candidates, project_skills))


def pop_chat_skills(payload: dict) -> dict:
    return {
        'chat_skills': payload.pop(CHAT_SKILLS_KEY, None),
        'project_skills': payload.pop(PROJECT_SKILLS_KEY, None),
        'invoked_skills': payload.pop(INVOKED_SKILLS_KEY, None),
    }
