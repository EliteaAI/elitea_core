""" Config, turn counting and persistence for the chat recap feature. """
import uuid
from datetime import datetime, timezone

from pylon.core.tools import log
from tools import db, this

DEFAULTS = {'min_turns': 6, 'every_n_turns': 3, 'timeout_seconds': 15, 'max_chars': 600}


def chat_recap_config(project_id: int) -> dict:
    cfg = this.descriptor.config.get('chat_recap_guardrail', {}) or {}
    disallowed = {
        int(x) for x in cfg.get('disallowed_project_ids', []) or []
        if isinstance(x, (int, float)) or (isinstance(x, str) and x.isdigit())
    }
    result = {k: max(1, int(cfg.get(k, v) or v)) for k, v in DEFAULTS.items()}
    result['enabled'] = bool(cfg.get('is_enabled', False)) and project_id not in disallowed
    return result


def _valid_uuid(value) -> bool:
    try:
        uuid.UUID(str(value))
        return True
    except (ValueError, AttributeError, TypeError):
        return False


def build_chat_recap_payload(project_id: int, conversation_id, sid) -> dict:
    """Payload block for the indexer; enabled only on the turns the recap should refresh."""
    cfg = chat_recap_config(project_id)
    if not cfg['enabled'] or not sid or not _valid_uuid(conversation_id):
        return {'enabled': False}
    try:
        from ..models.conversation import Conversation
        from ..models.message_group import ConversationMessageGroup
        from ..models.participants import Participant
        from ..models.enums.all import ParticipantTypes
        with db.get_session(project_id) as session:
            row = session.query(Conversation.id, Conversation.meta).filter(
                Conversation.uuid == str(conversation_id)).first()
            if not row:
                return {'enabled': False}
            # +1: the current user message is not stored yet when the payload is built
            turn = session.query(ConversationMessageGroup.id).join(
                Participant, Participant.id == ConversationMessageGroup.author_participant_id,
            ).filter(
                ConversationMessageGroup.conversation_id == row[0],
                Participant.entity_name == ParticipantTypes.user.value,
            ).count() + 1
    except Exception as e:
        log.debug(f"chat_recap: could not load conversation {conversation_id}: {e}")
        return {'enabled': False}
    if turn < cfg['min_turns'] or turn % cfg['every_n_turns']:
        return {'enabled': False}
    previous = ((row[1] or {}).get('recap') or {}).get('text') or ''
    return {
        **cfg, 'sid': sid, 'turn': turn, 'previous_recap': previous,
        'project_id': project_id, 'conversation_id': str(conversation_id),
    }


def store_chat_recap(project_id: int, conversation_id, text: str, turn, message_id, max_chars: int) -> dict | None:
    if not _valid_uuid(conversation_id):
        return None
    recap = {
        'text': text.strip()[:max_chars],
        'turn': turn,
        'message_id': message_id,
        'updated_at': datetime.now(timezone.utc).isoformat(),
    }
    try:
        from sqlalchemy import Integer, literal, or_
        from sqlalchemy.dialects.postgresql import JSONB
        from ..models.conversation import Conversation
        stored_turn = Conversation.meta['recap']['turn'].astext.cast(Integer)
        with db.get_session(project_id) as session:
            # Conditional in one statement: a late older result never replaces a newer recap
            updated = session.query(Conversation).filter(
                Conversation.uuid == str(conversation_id),
                or_(stored_turn.is_(None), stored_turn < int(turn or 0)),
            ).update(
                {Conversation.meta: Conversation.meta.op('||')(literal({'recap': recap}, type_=JSONB))},
                synchronize_session=False,
            )
            session.commit()
    except Exception as e:
        log.warning(f"chat_recap: could not store recap for conversation {conversation_id}: {e}")
        return None
    return recap if updated else None
