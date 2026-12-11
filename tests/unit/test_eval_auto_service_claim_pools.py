"""The drain's claim pools in SQL agree with ``eval_monitoring_rules.claim_pool`` for every mix of
environment mode, per-item monitoring mode and hybrid fallback flag.

``_pool_filters`` is lifted out of the service source and run against an in-memory SQLite table
with the item columns it reads, so the test needs neither Postgres nor the plugin's imports.
"""
import ast
import importlib.util
import itertools
import pathlib

import pytest
from sqlalchemy import JSON, Column, Integer, case, create_engine, func, or_, select
from sqlalchemy.orm import declarative_base

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
SERVICE = PLUGIN_ROOT / 'utils' / 'eval_auto_service.py'

Base = declarative_base()


class EvalAutoItem(Base):
    __tablename__ = 'eval_auto_item'
    id = Column(Integer, primary_key=True)
    meta = Column(JSON)


def _load_rules():
    spec = importlib.util.spec_from_file_location('eval_monitoring_rules_for_pools',
                                                  PLUGIN_ROOT / 'utils' / 'eval_monitoring_rules.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope='module')
def monitoring_rules():
    return _load_rules()


@pytest.fixture(scope='module')
def pool_filters(monitoring_rules):
    tree = ast.parse(SERVICE.read_text())
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_pool_filters')
    namespace = {
        'EvalAutoItem': EvalAutoItem, 'func': func, 'or_': or_, 'case': case,
        'monitoring_rules': monitoring_rules, 'LIVE_FALLBACK_KEY': 'live_fallback',
        'rules': type('rules', (), {'MODE_LIVE': 'live', 'MODE_HISTORY': 'history', 'MODE_HYBRID': 'hybrid'}),
    }
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SERVICE), 'exec'), namespace)
    return namespace['_pool_filters']


OVERRIDES = [None, 'live', 'history', 'hybrid']
FALLBACKS = [None, True, False]


def _metas():
    for override, fallback in itertools.product(OVERRIDES, FALLBACKS):
        meta = {}
        if override:
            meta['overrides'] = {'mode': override}
        if fallback is not None:
            meta['live_fallback'] = fallback
        yield meta


@pytest.fixture(scope='module')
def items():
    engine = create_engine('sqlite://')
    Base.metadata.create_all(engine)
    metas = list(_metas())
    with engine.begin() as conn:
        conn.execute(EvalAutoItem.__table__.insert(), [{'id': i + 1, 'meta': m} for i, m in enumerate(metas)])
    return engine, metas


@pytest.mark.parametrize('env_mode', ['live', 'history', 'hybrid'])
def test_every_item_lands_in_exactly_the_pool_the_rule_names(items, pool_filters, monitoring_rules, env_mode):
    engine, metas = items
    live, history = pool_filters(env_mode)
    with engine.connect() as conn:
        live_ids = set(conn.execute(select(EvalAutoItem.id).where(live)).scalars())
        history_ids = set(conn.execute(select(EvalAutoItem.id).where(history)).scalars())
    assert not live_ids & history_ids, 'an item would take a slot in both pools'
    for index, meta in enumerate(metas, start=1):
        expected = monitoring_rules.claim_pool(meta, env_mode)
        actual = 'live' if index in live_ids else 'history' if index in history_ids else None
        assert actual == expected, (meta, env_mode)


def test_the_drain_claims_through_the_shared_filters():
    tree = ast.parse(SERVICE.read_text())
    claim = ast.unparse(next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_claim'))
    assert "_pool_filters(settings['mode'])" in claim
    assert 'pending.filter(live_pool), live_free, rules.MODE_LIVE' in claim
    assert 'pending.filter(history_pool), history_free, rules.MODE_HISTORY' in claim
    # The launch reads the same per-item settings the claim used.
    process = ast.unparse(next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_process_claimed'))
    assert 'monitoring_rules.item_settings(settings, item.meta)' in process
