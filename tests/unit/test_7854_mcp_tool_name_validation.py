"""EliteaAI/elitea_issues#7854 (AC-47a): a `tool_name` that is not a tool of the MCP is a 400, not an empty 200.

`utils/run_tool_names.py` is loaded from source against small stand-in tables, and the statements it sends are compiled
to PostgreSQL SQL, so the scoping is checked on the real query. No database is needed.
"""
import pathlib
import sys
import types

import pytest
from fixtures.helpers import load_module_with_stubs
from sqlalchemy import BigInteger, Integer, Text, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = 'plugins.elitea_core'


class Base(DeclarativeBase):
    pass


class Conversation(Base):
    __tablename__ = 'chat_conversations'
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    meta: Mapped[dict] = mapped_column(JSONB)


class EliteATool(Base):
    __tablename__ = 'elitea_tools'
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    settings: Mapped[dict] = mapped_column(JSONB)


class ConversationMessageGroup(Base):
    __tablename__ = 'chat_message_groups'
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    conversation_id: Mapped[int] = mapped_column(Integer)


class MessageTraceStep(Base):
    __tablename__ = 'message_trace_steps'
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    message_group_id: Mapped[int] = mapped_column(Integer)
    kind: Mapped[str] = mapped_column(Text)
    tool_name: Mapped[str] = mapped_column(Text)


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def scalar(self):
        return self._rows[0] if self._rows else None

    def scalars(self):
        return self

    def all(self):
        return list(self._rows)


class Session:
    """Answers the toolkit row with `settings` and the run history with `called`; keeps every statement it got."""

    def __init__(self, settings, called=()):
        self.settings, self.called, self.statements = settings, list(called), []

    def execute(self, statement):
        self.statements.append(statement)
        if EliteATool.__table__ in statement.get_final_froms():
            return _Result([self.settings])
        wanted = {name for value in statement.compile().params.values() if isinstance(value, list) for name in value}
        return _Result([name for name in self.called if name in wanted])

    def sql(self, index):
        return ' '.join(str(self.statements[index].compile(
            dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True})).split())


@pytest.fixture
def helper(isolated_sys_modules):
    for name in ('plugins', PACKAGE, f'{PACKAGE}.models', f'{PACKAGE}.utils'):
        package = types.ModuleType(name)
        package.__path__ = []
        sys.modules[name] = package
    sys.modules[f'{PACKAGE}.models.conversation'] = types.SimpleNamespace(Conversation=Conversation)
    sys.modules[f'{PACKAGE}.models.elitea_tools'] = types.SimpleNamespace(EliteATool=EliteATool)
    sys.modules[f'{PACKAGE}.models.enums'] = types.ModuleType(f'{PACKAGE}.models.enums')
    sys.modules[f'{PACKAGE}.models.enums'].__path__ = []
    sys.modules[f'{PACKAGE}.models.enums.all'] = types.SimpleNamespace(
        ParticipantTypes=types.SimpleNamespace(toolkit=types.SimpleNamespace(value='toolkit')))
    sys.modules[f'{PACKAGE}.models.message_group'] = types.SimpleNamespace(
        ConversationMessageGroup=ConversationMessageGroup)
    sys.modules[f'{PACKAGE}.models.message_trace_step'] = types.SimpleNamespace(MessageTraceStep=MessageTraceStep)
    return load_module_with_stubs(PLUGIN_ROOT / 'utils' / 'run_tool_names.py', f'{PACKAGE}.utils.run_tool_names')


VISIBLE = select(Conversation.id).where(Conversation.id > 0)


def _unknown(helper, session, requested, toolkit_id=7):
    return helper.unknown_tool_names(session, toolkit_id, requested, VISIBLE)


def test_a_selected_tool_is_known_and_the_run_history_is_not_read(helper):
    session = Session({'selected_tools': ['getUser', 'getPost']})

    assert _unknown(helper, session, ['getUser', 'getPost']) == []
    assert len(session.statements) == 1  # the toolkit row only: the usual request costs one primary key lookup


def test_a_name_that_is_neither_selected_nor_called_is_unknown_in_the_order_asked(helper):
    session = Session({'selected_tools': ['getUser']}, called=[])

    assert _unknown(helper, session, ['zed', 'getUser', 'ahead']) == ['zed', 'ahead']


def test_a_tool_deselected_since_still_filters_its_old_runs(helper):
    session = Session({'selected_tools': ['getUser']}, called=['getPost'])

    assert _unknown(helper, session, ['getUser', 'getPost']) == []


def test_the_run_history_is_asked_only_for_the_names_the_toolkit_does_not_hold(helper):
    session = Session({'selected_tools': ['getUser']}, called=[])

    _unknown(helper, session, ['getUser', 'ghost'])

    history = session.sql(1)
    assert "message_trace_steps.tool_name IN ('ghost')" in history
    assert 'getUser' not in history
    assert 'DISTINCT' in history


@pytest.mark.parametrize('settings', [{}, {'selected_tools': []}, {'selected_tools': 'getUser'}, None])
def test_a_toolkit_with_no_selected_tools_offers_every_tool_so_nothing_is_rejected(helper, settings):
    # An empty selection means "every tool": a real tool with no runs must stay an empty 200, not a 400
    session = Session(settings)

    assert _unknown(helper, session, ['deleteUser']) == []
    assert len(session.statements) == 1


def test_a_selection_of_names_that_are_not_strings_offers_every_tool(helper):
    assert _unknown(helper, Session({'selected_tools': [7, None]}), ['anything']) == []


def test_the_history_is_scoped_to_this_toolkit_by_participant_type_and_id(helper):
    session = Session({'selected_tools': ['getUser']})

    _unknown(helper, session, ['ghost'], toolkit_id=7)

    history = session.sql(1)
    assert "((chat_conversations.meta['single_participant']) ->> 'entity_name') = 'toolkit'" in history
    assert "((chat_conversations.meta['single_participant']['entity_meta']) ->> 'id') = '7'" in history
    assert "message_trace_steps.kind = 'tool_call'" in history


def test_the_history_reads_only_the_runs_the_caller_may_list(helper):
    # An answer that ignored visibility would tell whether a tool was called in someone else's private run
    session = Session({'selected_tools': ['getUser']})

    _unknown(helper, session, ['ghost'])

    assert 'chat_message_groups.conversation_id IN (SELECT chat_conversations.id' in session.sql(1)
    assert 'chat_conversations.id > 0' in session.sql(1)
