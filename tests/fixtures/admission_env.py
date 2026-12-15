"""A real-SQL harness for the governed admission code (#6756, C-1009).

The plugin's own models, digest, binding state, admission and binding-admin files are loaded from
disk and run against SQLite files (one per project, like the per-project schemas), so the
statements the plugin sends are executed, not mocked. Only the Pylon runtime is faked: ``tools``
(``db``, ``auth``, ``this``), ``flask`` and the tracing audit methods. The audit fake validates each
event against the real ``SecurityAuditEventV1`` model when the tracing plugin is checked out next to
this one, so a wrong field or a secret-shaped value fails here.

The caller saves ``sys.modules`` before ``install`` and restores it after (see ``admission_env`` in
the ``test_6756_*`` files): the stubs must not leak into other suites.
"""
import ast
import base64
import importlib
import json
import os
import sys
import threading
import time
import types
import uuid
import warnings
from collections import OrderedDict
from pathlib import Path

import pytest

from fixtures import identity
from fixtures.helpers import load_module_with_stubs

# The sealed transport (shared plugin) imports these; they must be in ``sys.modules`` before a suite saves it, or a
# suite that restores it afterwards leaves the next one with a second copy of their classes (HashAlgorithm and co.)
try:
    import cryptography.exceptions  # noqa: F401
    import cryptography.hazmat.primitives.asymmetric.x25519  # noqa: F401
    import cryptography.hazmat.primitives.ciphers.aead  # noqa: F401
    import cryptography.hazmat.primitives.hashes  # noqa: F401
    import cryptography.hazmat.primitives.kdf.hkdf  # noqa: F401
    import cryptography.hazmat.primitives.serialization  # noqa: F401
except ImportError:   # the transport tests skip; everything else runs
    pass

PKG = identity.PKG
TRACING_EVENT_MODEL = Path("tracing") / "models" / "security_audit_event.py"


def find_tracing_event_model(plugin_root: Path):
    """The tracing plugin's audit event model, found by walking up to the first ancestor that holds it (the plugin
    directory in a plain checkout, the same one from a ``wt/`` worktree), or None. A checkout of a ``wt/`` worktree of
    tracing whose model already has ``would_deny`` (#7120) wins over one that has not, so the audit-only events are
    validated against the real schema as soon as it exists."""
    for directory in (plugin_root, *plugin_root.parents):
        candidates = [directory / TRACING_EVENT_MODEL]
        tracing_wt = directory / "tracing" / "wt"
        if tracing_wt.is_dir():
            candidates += sorted(tracing_wt.glob("*/models/security_audit_event.py"))
        candidates = [candidate for candidate in candidates if candidate.is_file()]
        for marker in ("platform_operation", "would_deny"):   # the newest schema first (#7214, then #7120)
            for candidate in candidates:
                if marker in candidate.read_text():
                    return candidate
        if candidates:
            return candidates[0]
    return None


def find_secret_store_transport(plugin_root: Path):
    """The shared plugin's sealed transport (``tools/secret_stores/transport.py``), found by walking up to the first
    ancestor that holds the shared plugin with it: the plugin directory in a plain checkout, a ``wt/`` worktree of it
    from a worktree. None when no checkout has it."""
    for directory in (plugin_root, *plugin_root.parents):
        shared = directory / "shared"
        candidates = [shared / "tools" / "secret_stores" / "transport.py"]
        candidates += sorted((shared / "wt").glob("*/tools/secret_stores/transport.py")) if (shared / "wt").is_dir() else []
        for candidate in candidates:
            if candidate.is_file():
                return candidate
    return None


class FakeRedis:
    """The few commands the release counter and the probe ticket use, with the TTLs they set."""

    def __init__(self):
        self.values, self.ttls, self.calls, self.raises = {}, {}, [], None
        self.lock = threading.Lock()   # MULTI/EXEC: a transaction pipeline runs its commands without interleaving
        self.executes = 0               # pipelines sent: a round trip each, however many commands they carry

    def _hit(self, name, *args):
        self.calls.append((name, *args))
        if self.raises:
            raise self.raises

    def set(self, key, value, ex=None):
        self._hit("set", key)
        self.values[key], self.ttls[key] = value, ex
        return True

    def get(self, key):
        self._hit("get", key)
        value = self.values.get(key)
        time.sleep(0.001)   # lets a second reader in between a GET and a DEL that are not one transaction
        return value

    def delete(self, key):
        self._hit("delete", key)
        self.ttls.pop(key, None)
        return 1 if self.values.pop(key, None) is not None else 0

    def exists(self, key):
        self._hit("exists", key)
        return 1 if key in self.values else 0

    def decr(self, key):
        self._hit("decr", key)
        self.values[key] = int(self.values.get(key, 0)) - 1
        return self.values[key]

    def incr(self, key):
        self._hit("incr", key)
        self.values[key] = int(self.values.get(key, 0)) + 1
        return self.values[key]

    def expire(self, key, seconds):
        self._hit("expire", key)
        self.ttls[key] = seconds

    def pipeline(self, transaction=False):
        redis, queued = self, []

        class _Pipe:
            def get(self_inner, key):
                queued.append(lambda: redis.get(key))

            def delete(self_inner, key):
                queued.append(lambda: redis.delete(key))

            def incr(self_inner, key):
                queued.append(lambda: redis.incr(key))

            def decr(self_inner, key):
                queued.append(lambda: redis.decr(key))

            def set(self_inner, key, value, ex=None):
                queued.append(lambda: redis.set(key, value, ex=ex))

            def exists(self_inner, key):
                queued.append(lambda: redis.exists(key))

            def expire(self_inner, key, seconds):
                queued.append(lambda: redis.expire(key, seconds))

            def execute(self_inner):
                redis.executes += 1
                if not transaction:
                    return [step() for step in queued]
                with redis.lock:
                    return [step() for step in queued]

        return _Pipe()


class RecordingLog:
    def __init__(self):
        self.lines = []

    def _add(self, message, *args):
        try:
            self.lines.append(message % args if args else str(message))
        except Exception:  # pylint: disable=W0703
            self.lines.append(str(message))

    info = warning = error = debug = exception = lambda self, message, *args, **kwargs: self._add(message, *args)


def principal(user_id=42, *, verified=True, epochs=None, tid="tid-1", oid=None):
    """What ``auth.verify_identity`` returns for a good session user."""
    evidence = (
        {"type": "verified_user", "issuer": "https://issuer", "tid": tid, "oid": oid or f"oid-{user_id}",
         "delegation_ref": f"uti-{user_id}", "audience": "api://elitea"}
        if verified else {"type": "asserted_user", "issuer": "elitea:pat", "subject": f"user:{user_id}"}
    )
    return {"kind": "user" if verified else "legacy_pat", "user_id": user_id, "subject_ref": f"user:{user_id}",
            "evidence": evidence, "expires_at": None, "epochs": epochs or {"user": 3, "token": 0}}


class Env:  # pylint: disable=R0902,R0904
    def __init__(self, ns, tmp_path):
        self.ns = ns
        self.tmp_path = tmp_path
        self.runs = 0
        self.reset()

    # --- state ---------------------------------------------------------------------------------

    def _resolve_title(self, project_id, settings, user_id):
        key = (project_id, settings.get("elitea_title"), bool(settings.get("private")), user_id)
        self.title_calls.append(key)
        if key not in self.title_resolutions:
            raise LookupError("no such configuration")
        return {**settings, "configuration_type": "jira", **self.title_resolutions[key]}

    def reset(self):
        self.runs += 1
        self.dir = self.tmp_path / f"t{self.runs}"
        self.dir.mkdir()
        self.engines = {}
        self.sessions = []              # (project_id, session) in the order they were opened
        self.open_sessions = 0          # how many are open right now (a pooled connection each)
        self.max_open_sessions = 0
        self.log = self.ns.log
        self.log.lines.clear()
        self.sio_users = {}
        self.in_request = False
        self.g = types.SimpleNamespace()
        # audit fake
        self.audit_allowed = True
        self.audit_allowed_raises = False
        self.recorded = []              # (session, event) written in the caller's transaction
        self.denied = []                # events written on their own transaction
        self.record_raises = None
        self.autocommit_raises = None
        self.tracing_calls = 0
        # auth fake
        self.verify_calls = []
        self.token_scopes = {}          # token id -> auth.token_scope answer (#7336); a missing id is a legacy token
        self.token_scope_calls = []
        self.token_scope_raises = None
        self.user_rows = {}             # user id -> auth.get_user row (#7336: a scoped token's owner and IdP link)
        self.verify_result = {"ok": True, "principal": principal()}
        self.verify_raises = None
        self.epoch_calls = []
        self.epochs = {42: {"active": True, "user": 3, "token": 0}, 43: {"active": True, "user": 5, "token": 0}}
        self.epochs_raise = False
        self.idp_links = {}             # (issuer, tid, oid) -> user row, for auth.get_user_by_idp_subject (#6947)
        self.idp_raises = None
        self.facts_version = 3          # credential_facts_version of the secrets plugin
        self.verifier_configured = True
        self.auth_mode = "rpc"
        self.has_audit_method = True
        self.audit_has_would_deny = True   # the audit schema knows the would_deny field (tracing #7120)
        # credential governance fakes (the facts methods of `configurations` and `secrets`, #6757)
        self.configurations = {}        # (project_id, uuid) -> {id, project_id, type, section, generation}
        self.references = []            # rows as `credential_use_facts` returns them, plus project_id/configuration_id
        self.grants = {}                # (project_id, grant key string) -> {grant_id, state, ...}
        self.revoked_binding_grants = []   # (project_id, binding id, actor, reason) per call (#7228)
        # (#7228) what the run's resolver (``configurations_expand``) gives a stored title selector:
        # (project_id, title, private, user_id) -> {configuration_uuid, configuration_project_id}; else LookupError
        self.title_resolutions = {}
        self.title_calls = []
        if getattr(self.ns, "credential_decision", None) is not None:
            self.ns.credential_decision._expand_selector = self._resolve_title
        self.permissions = {42: {"credentials.use"}, 43: {"credentials.use"}}
        self.permission_calls = []
        self.configuration_calls = []   # (project_id, uuids)
        self.secrets_calls = []         # (project_id, config_ids, grant_keys, ref_ids)
        self.missing_modules = set()    # plugin names whose module is not installed
        self.configurations_raises = None
        self.secrets_raises = None
        self.permissions_raise = None
        self.schemas = {}               # toolkit type -> schema (provider hub), as `find_toolkit_schema_by_type_everywhere`
        self.static_types = set()       # the types of `schemas` that are static (the same for everyone)
        self.schema_degraded = False    # the lookup could not read the personal project
        # credential release and probe fakes (#6946)
        self.secret_fields = {}         # configuration type -> secret field paths (`configuration_secret_fields`)
        self.unregistered_types = set() # types `configuration_secret_fields` leaves out
        self.secret_field_calls = []
        self.secret_fields_raises = None
        self.material = {}              # credential ref id -> {field path: value}
        self.delegations = {}           # credential ref id -> descriptor of an Entra-delegated reference (#6756)
        self.secrets_extra = {}         # name -> callable added to the fake secrets plugin (#7131 offline material)
        self.release_calls = []         # (project_id, ref_id, generation, release_id, actor_ref, allow_validated)
        self.release_reply = None       # a fixed answer of `release_credential_material`
        self.batch_store = False        # does the secrets plugin offer `release_credential_materials` (perf PR 2)
        self.batch_release_calls = []   # (project_id, items, release_id, actor_ref) of `release_credential_materials`
        self.batch_reply = None         # a fixed answer of `release_credential_materials`
        self.release_raises = None
        self.redis = FakeRedis()
        self.capable = True             # does a live worker support the governed tasks
        self.capability_asks = []
        self.started = []               # (task_name, kwargs, pool, meta) of start_task
        self.start_result = "task-1"
        self.start_raises = None
        self.task_result = None         # what join_task returns for the probe
        self.stopped = []
        self.at_start = ({}, {})
        self.stored_configuration = None   # what the probe reads as the saved configuration (None: not found)
        self.schema_calls = []
        # operator API reads (#7105)
        self.users = {}                 # user id -> email, for auth.list_users
        self.list_users_raises = None
        self.list_users_calls = []
        self.digest_inputs = {}         # version id -> what digest_inputs_for_version returns
        # digests
        self.digests = {}
        self.fail_commit_once = None
        self.digest_calls = 0
        self.ns.adm._now = self.ns.real_now  # pylint: disable=W0212
        self.ns.credential_decision.forget_secret_fields()
        if hasattr(self.ns, "install_fakes"):
            self.ns.install_fakes(self)

    def delegated_value(self, row, generation):
        """What the secrets release answers for an Entra-delegated reference: its descriptor, never a value (#6756)."""
        return types.SimpleNamespace(generation=generation, delegation={
            **self.delegations[row["ref_id"]], "ownership_class": row["ownership_class"],
            "custodian_subject_ref": row.get("custodian_subject_ref")})

    def poison(self):
        """Any use of the runtime dependencies from now on fails the test."""
        def boom(*args, **kwargs):
            raise AssertionError("a runtime dependency was used")
        self.sio_users = _Poison()
        self.ns.tools.auth.sio_users = self.sio_users
        self.ns.tools.auth.verify_identity = boom
        self.ns.tools.auth.read_identity_epochs = boom
        self.ns.tools.db.get_session = boom
        self.ns.tools.this.for_module = boom
        self.ns.flask.has_request_context = boom
        self.ns.tools.secret_stores.get_store = boom

    def unpoison(self):
        self.sio_users = {}
        vars(self.ns.tools.secret_stores).pop("get_store", None)
        self.ns.install_fakes(self)

    # --- databases -----------------------------------------------------------------------------

    def engine(self, project_id):
        if project_id not in self.engines:
            sa = self.ns.sa
            engine = sa.create_engine(f"sqlite:///{self.dir}/p{project_id}.db").execution_options(
                schema_translate_map={"tenant": None})
            # PostgreSQL's jsonb_array_length, used by a CHECK of the mandate table, for SQLite
            sa.event.listen(engine, "connect", lambda conn, _: conn.create_function(
                "jsonb_array_length", 1, lambda value: len(json.loads(value)), deterministic=True))
            if project_id is None:   # the public schema (the governance switch tables) is a database of its own
                public = self.dir / "public.db"
                sa.event.listen(engine, "connect", lambda conn, _: conn.execute(f"ATTACH DATABASE '{public}' AS public"))
            self.ns.Base.metadata.create_all(engine)
            self.engines[project_id] = engine
        return self.engines[project_id]

    def get_session(self, project_id):
        env = self

        class _Scope:
            def __enter__(self_inner):
                self_inner.session = env.ns.CountingSession(env, bind=env.engine(project_id))
                env.sessions.append((project_id, self_inner.session))
                env.open_sessions += 1
                env.max_open_sessions = max(env.max_open_sessions, env.open_sessions)
                return self_inner.session

            def __exit__(self_inner, *exc):
                self_inner.session.close()
                env.open_sessions -= 1
                return False

        return _Scope()

    def query(self, project_id, model, *where):
        with self.ns.sa_orm.Session(self.engine(project_id)) as session:
            statement = self.ns.sa.select(model)
            for clause in where:
                statement = statement.where(clause)
            return list(session.execute(statement).scalars())

    # --- seeding -------------------------------------------------------------------------------

    def add_version(self, project_id, version_id, application_id, name=None, **definition):
        """``definition``: ``agent_type``, ``instructions``, ``llm_settings`` for the suites that digest for real."""
        with self.ns.sa_orm.Session(self.engine(project_id)) as session:
            session.add(self.ns.ApplicationVersion(
                id=version_id, application_id=application_id, name=name, **definition))
            session.commit()

    def add_application(self, project_id, application_id, name):
        """Needs ``ns.Application``: a suite that reads application names defines it on ``ns.Base`` itself (another
        suite defines a different ``applications`` table on the same base, so the harness cannot)."""
        with self.ns.sa_orm.Session(self.engine(project_id)) as session:
            session.add(self.ns.Application(id=application_id, name=name))
            session.commit()

    def add_binding(self, project_id, application_id, version_id, *, state="active", mode="elitea_native",
                    digest=None, epoch=0, binding_id=None):
        digest = digest or self.digests.setdefault(version_id, "adv1:" + f"{version_id:064x}")
        binding_id = binding_id or uuid.uuid4()
        row = self.ns.models.AgentIdentityBinding(
            id=binding_id, project_id=project_id, application_id=application_id,
            version_id=version_id, identity_mode=mode, definition_digest=digest, state=state,
            revocation_epoch=epoch,
            approval_ref="appr-1" if state == "active" else None,
            policy_revision="rev-1" if state == "active" else None,
        )
        with self.ns.sa_orm.Session(self.engine(project_id)) as session:
            session.add(row)
            session.commit()
        return binding_id

    def seed_agent(self, project_id=1, application_id=7, version_id=70, **binding):
        """An application version with one active binding; returns the binding id."""
        self.add_version(project_id, version_id, application_id)
        return self.add_binding(project_id, application_id, version_id, **binding)

    def add_toolkit(self, project_id, version_id, tool_id, kind, settings, selected=("run",)):
        """A toolkit row of a version, as the digest and the credential decision read it."""
        with self.ns.sa_orm.Session(self.engine(project_id)) as session:
            session.add(self.ns.EliteATool(id=tool_id, type=kind, settings=settings))
            session.add(self.ns.EntityToolMapping(
                tool_id=tool_id, entity_version_id=version_id, entity_type="agent", selected_tools=list(selected)))
            session.commit()

    def module(self, *, governed=True, audit=False, unavailable=False, effective=None, **settings):
        """The fake module. ``governed``: enforce; ``audit``: audit only (``governed`` is then False);
        ``unavailable``: the mode is on and the preflight fails; ``effective``: a resolved state to run as."""
        adm, gs = self.ns.adm, self.ns.governance_settings
        mode = "enforce" if governed and not audit else ("audit_only" if audit else "off")
        revision = "rev-1" if mode != "off" else None
        effective = effective or gs.Effective(
            mode=mode, policy_revision=revision, admit_legacy_pat=settings.get("admit_legacy_pat", False),
            allow_runtime_domain_binding=settings.get("allow_runtime_domain_binding", False),
            allow_development_runs=settings.get("allow_development_runs", False),
            environment=settings.get("environment"), capped=False, unavailable=unavailable, read="ok")
        return types.SimpleNamespace(
            governance_effective=effective,
            governance_profile=effective.profile,
            admission_settings=adm.AdmissionSettings(**settings),
            _context_by_task=OrderedDict(),
            _context_lock=threading.Lock(),
            _mandate_tickets=self.ns.mandate_admission.TicketStore(),
            task_node=types.SimpleNamespace(
                stop_task=lambda task_id: self.stopped.append(task_id),
                start_task=self._start_task, join_task=lambda task_id, timeout=None: self.task_result),
            get_redis_client=lambda: self.redis,
            worker_capabilities=types.SimpleNamespace(has_capable_worker=self._has_capable_worker),
        )

    def _has_capable_worker(self, required):
        self.capability_asks.append(frozenset(required))
        return self.capable

    def _start_task(self, name, **kwargs):
        if self.start_raises:
            raise self.start_raises
        self.started.append((name, kwargs.get("kwargs"), kwargs.get("pool"), kwargs.get("meta")))
        self.at_start = dict(self.redis.values), dict(self.redis.ttls)   # what Redis held when the task was started
        return self.start_result

    def request(self, **over):
        values = dict(project_id=1, binding_project_id=1, application_id=7, version_id=70, run_kind="interactive",
                      entry_point="chat_sio", caller_type="user", caller_id=42, caller_reference="cookie-secret-value")
        values.update(over)
        return self.ns.AdmissionRequest(**values)


class _Poison(dict):
    def get(self, *args, **kwargs):
        raise AssertionError("sio_users was read")

    __getitem__ = get


def install(plugin_root: Path, tmp_path: Path) -> types.SimpleNamespace:  # pylint: disable=R0914,R0915
    ns = identity.install(plugin_root)
    sa = importlib.import_module("sqlalchemy")
    sa_orm = importlib.import_module("sqlalchemy.orm")
    postgresql = importlib.import_module("sqlalchemy.dialects.postgresql")
    compiler = importlib.import_module("sqlalchemy.ext.compiler")
    tools = ns.tools

    @compiler.compiles(postgresql.JSONB, "sqlite")
    def _jsonb(element, compiler_, **kw):  # pylint: disable=W0613
        return "JSON"

    base = tools.db.Base
    ns.log = RecordingLog()
    sys.modules["pylon.core.tools"].log = ns.log

    class ApplicationVersion(base):  # a stand-in with the columns admission and the operator API read
        __tablename__ = "application_versions"
        __table_args__ = {"schema": "tenant"}
        id = sa.Column(sa.Integer, primary_key=True)
        application_id = sa.Column(sa.Integer, nullable=False)
        name = sa.Column(sa.String, nullable=True)
        agent_type = sa.Column(sa.String, nullable=True)       # what the digest of the definition reads (#7105)
        instructions = sa.Column(sa.String, nullable=True)
        llm_settings = sa.Column(postgresql.JSONB, nullable=True)

    class EliteATool(base):  # stand-ins with the columns the credential decision reads
        __tablename__ = "elitea_tools"
        __table_args__ = {"schema": "tenant"}
        id = sa.Column(sa.Integer, primary_key=True)
        type = sa.Column(sa.String, nullable=False)
        settings = sa.Column(postgresql.JSONB, nullable=False)
        name = sa.Column(sa.String, nullable=True)        # the toolkit mandate list and picker (#7305)
        meta = sa.Column(postgresql.JSONB, nullable=True)  # its index schedules (#7305)

    class EntityToolMapping(base):
        __tablename__ = "entity_tool_mapping"
        __table_args__ = {"schema": "tenant"}
        id = sa.Column(sa.Integer, primary_key=True)
        tool_id = sa.Column(sa.Integer, nullable=False)
        entity_version_id = sa.Column(sa.Integer, nullable=False)
        entity_type = sa.Column(sa.String, nullable=False)
        selected_tools = sa.Column(postgresql.JSONB, nullable=True)

    @compiler.compiles(sa.sql.elements.BinaryExpression, "sqlite")
    def _jsonb_contains(element, compiler_, **kw):
        """SQLite has no ``@>``: emulate the two probes the plugin sends, a list holding one ``credential_ref`` and
        an object with some keys."""
        if getattr(element.operator, "opstring", None) == "@>":
            left, right = compiler_.process(element.left, **kw), compiler_.process(element.right, **kw)
            probe = getattr(element.right, "value", None)
            if isinstance(probe, dict):   # an object holding these keys (the mandate subject of a context, #6947)
                return " AND ".join(
                    f"json_extract({left}, '$.{key}') = json_extract({right}, '$.{key}')" for key in probe)
            return (f"EXISTS (SELECT 1 FROM json_each({left}) AS je WHERE "
                    f"json_extract(je.value, '$.credential_ref') = json_extract({right}, '$[0].credential_ref'))")
        return compiler_.visit_binary(element, **kw)

    for table in base.metadata.tables.values():  # PostgreSQL-only defaults do not exist on SQLite
        for column in table.columns:
            if column.server_default is not None and "jsonb" in str(getattr(column.server_default, "arg", "")):
                column.server_default = None

    for name in ("plugins", PKG, f"{PKG}.models", f"{PKG}.models.pd", f"{PKG}.models.enums", f"{PKG}.utils"):
        package = sys.modules.get(name) or types.ModuleType(name)
        package.__path__ = []
        sys.modules[name] = package
    models_all = types.ModuleType(f"{PKG}.models.all")
    models_all.ApplicationVersion = ApplicationVersion
    sys.modules[f"{PKG}.models.all"] = models_all
    tool_models = types.ModuleType(f"{PKG}.models.elitea_tools")
    tool_models.EliteATool, tool_models.EntityToolMapping = EliteATool, EntityToolMapping
    sys.modules[tool_models.__name__] = tool_models
    enums = types.ModuleType(f"{PKG}.models.enums.all")
    enums.ToolEntityTypes = types.SimpleNamespace(agent=types.SimpleNamespace(value="agent"))
    sys.modules[enums.__name__] = enums
    # the real scanner of expanded configurations, lifted from the module that is too heavy to import here
    scanner = next(node for node in ast.parse((plugin_root / "utils" / "application_utils.py").read_text()).body
                   if isinstance(node, ast.FunctionDef) and node.name == "_find_configurations_in_settings")
    utils_application = types.ModuleType(f"{PKG}.utils.application_utils")
    exec(compile(ast.Module([scanner], []), "application_utils.py", "exec"), utils_application.__dict__)  # pylint: disable=W0122
    sys.modules[utils_application.__name__] = utils_application
    application_tools = types.ModuleType(f"{PKG}.utils.application_tools")
    sys.modules[application_tools.__name__] = application_tools
    ns.application_tools = application_tools
    tools.auth = types.SimpleNamespace()
    tools.this = types.SimpleNamespace()
    # (#7228) the OpenAPI registry the material classifier reads: an empty one (a test sets its own spec)
    tools.openapi_registry = types.SimpleNamespace(get_combined_spec=lambda full=True: {"paths": {}},
                                                   get_mcp_api_tools=lambda *a, **k: [])
    tools.config.ADMINISTRATION_MODE, tools.config.DEFAULT_MODE = "administration", "default"

    def load(kind, name):
        return load_module_with_stubs(plugin_root / kind / f"{name}.py", f"{PKG}.{kind.replace('/', '.')}.{name}")

    ns.exceptions = load("utils", "exceptions")
    ns.governance = load("utils", "governance")
    ns.settings_models = load("models", "governance_settings")
    ns.governance_settings = load("utils", "governance_settings")
    ns.envelope = load("models/pd", "task_envelope")
    ns.run_id = load("utils", "run_id")
    # the run ticket the dispatch wrapper mints outside enforce (#6748); its conversation lookup is not reached here
    sys.modules.setdefault(f"{PKG}.models.message_group", types.SimpleNamespace(ConversationMessageGroup=None))
    ns.capability_ticket = load("utils", "capability_ticket")
    ns.pd_admission = load("models/pd", "admission")
    load("utils", "security_metrics_client")  # worker_capabilities counts through it (#6754)
    ns.caps = load("utils", "worker_capabilities")
    ns.schema_registry_version = load("utils", "schema_registry_version")
    ns.credential_decision = load("utils", "credential_decision")
    ns.credential_slots = load("utils", "credential_slots")
    ns.mandate_state = load("utils", "mandate_state")
    ns.trigger_principal = load("utils", "trigger_principal")
    load("utils", "mcp_versioning")
    ns.internal_base_url = load("utils", "internal_base_url")   # the internal toolkits' base URL (#7278)
    ns.internal_base_url.host_resolves = lambda host: True   # no real DNS in a unit test
    ns.internal_obo = load("utils", "internal_obo")   # the run token admission mints (#7214)
    ns.entra_host = load("utils", "entra_host")   # the host rule that entra_obo imports
    ns.entra_obo = load("utils", "entra_obo")   # the on-behalf-of exchange of Entra-delegated credentials (#6756)
    ns.mandate_identity = load("utils", "mandate_identity")   # a mandate owner's offline consent (#7131)
    ns.token_models = load("models", "api_token_identity")   # a scoped token owner's offline consent (#7337)
    ns.token_identity = load("utils", "token_identity")
    ns.adm = load("utils", "admission")
    ns.token_scope = load("utils", "token_scope")   # what a scoped API token may do on a request (#7336)
    ns.credential_release = load("utils", "credential_release")
    ns.credential_probe = load("utils", "credential_probe")
    ns.binding_admin = load("utils", "binding_admin")
    ns.governance_inbox = load("utils", "governance_inbox")   # the project inbox's escalation (#7269)
    ns.binding_queries = load("utils", "binding_queries")
    ns.binding_api = load("utils", "binding_api")
    ns.pd_binding_api = load("models/pd", "binding_api")
    ns.mandate_admission = load("utils", "mandate_admission")
    ns.authoring = load("utils", "authoring")
    ns.trigger_governance = load("utils", "trigger_governance")
    ns.real_now = ns.adm._now  # pylint: disable=W0212

    class CountingSession(sa_orm.Session):
        def __init__(self, env, **kwargs):
            super().__init__(**kwargs)
            self.env = env
            self.commits = 0

        def commit(self):
            if self.env.fail_commit_once is not None:
                error, self.env.fail_commit_once = self.env.fail_commit_once, None
                raise error
            self.commits += 1
            return super().commit()

    ns.EliteATool, ns.EntityToolMapping = EliteATool, EntityToolMapping
    ns.sa, ns.sa_orm, ns.Base = sa, sa_orm, base
    ns.CountingSession = CountingSession
    ns.ApplicationVersion = ApplicationVersion
    ns.AdmissionRequest = ns.pd_admission.AdmissionRequest
    ns.postgresql = postgresql

    # --- the event model of the tracing plugin: audit events are validated against it, so it must exist ---
    event_model = find_tracing_event_model(plugin_root)
    if os.environ.get("ELITEA_TEST_NO_TRACING"):  # reproduce the single-plugin CI checkout locally
        event_model = None
    if event_model is None:
        # CI checks out this plugin alone: say so loudly (warning + the schema test skips) instead of passing silently
        warnings.warn("tracing model not found: no ancestor of elitea_core holds " + str(TRACING_EVENT_MODEL)
                      + "; audit events are not validated against SecurityAuditEventV1 in this run", stacklevel=1)
        ns.event_model = None
    else:
        ns.event_model = load_module_with_stubs(event_model, "tracing_security_audit_event_6756")

    # --- the sealed transport of the shared plugin (real code, found next to this plugin) -------
    transport_file = None if os.environ.get("ELITEA_TEST_NO_SHARED") else find_secret_store_transport(plugin_root)
    secret_stores = types.ModuleType("shared_secret_stores_6946")
    secret_stores.__path__ = []
    sys.modules[secret_stores.__name__] = secret_stores
    try:
        if transport_file is None:
            raise ImportError("not found")
        ns.transport = load_module_with_stubs(transport_file, f"{secret_stores.__name__}.transport")
        ns.keypair = ns.transport.generate_recipient_keypair
    except ImportError:   # CI checks out this plugin alone, or cryptography is not installed
        warnings.warn(
            "shared transport not found (or cryptography missing): the tests that seal or open a release are skipped"
            " in this run; everything else runs", stacklevel=1)
        ns.transport = None
        # a stand-in that only has what startup checks look for; it cannot seal
        standin = types.ModuleType(f"{secret_stores.__name__}.transport")
        standin.seal = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("no sealed transport in this run"))
        sys.modules[standin.__name__] = standin
        # a key that parses (32 bytes, base64) for the requests that are refused before anything is sealed
        ns.keypair = lambda: (None, base64.b64encode(os.urandom(32)).decode("ascii"))
    tools.secret_stores = secret_stores

    def need_transport():
        """Skip the calling test when this run has no sealed transport."""
        if ns.transport is None:
            pytest.skip("shared sealed transport not available in this run")

    ns.need_transport = need_transport

    # --- fakes ---------------------------------------------------------------------------------
    flask = types.ModuleType("flask")
    flask.g = types.SimpleNamespace()
    flask.has_request_context = lambda: False
    sys.modules["flask"] = flask
    ns.flask = flask

    def install_fakes(env):
        flask.has_request_context = lambda: env.in_request
        flask.g = env.g
        tools.db.get_session = env.get_session
        tools.auth.sio_users = env.sio_users

        def verify_identity(evidence, *, admitted_kinds):
            env.verify_calls.append((dict(evidence), frozenset(admitted_kinds)))
            if env.verify_raises:
                raise env.verify_raises
            return env.verify_result

        def read_identity_epochs(auth_type, auth_id):
            env.epoch_calls.append((auth_type, auth_id))
            if env.epochs_raise:
                raise RuntimeError("auth unreachable")
            return env.epochs.get(auth_id)

        tools.auth.verify_identity = verify_identity
        tools.auth.read_identity_epochs = read_identity_epochs
        tools.auth.auth_mode = env.auth_mode
        tools.auth.identity_verifier = types.SimpleNamespace(configured=lambda kind: env.verifier_configured)

        def validated(event):
            if ns.event_model is not None:
                model = ns.event_model.SecurityAuditEventV1
                # a tracing checkout from before #7120 has no would_deny: validate the rest, the tests assert it
                shown = event if "would_deny" in model.model_fields else {
                    key: value for key, value in event.items() if key != "would_deny"}
                model.model_validate(shown)
            return event

        def allowed_local():
            env.tracing_calls += 1
            if env.audit_allowed_raises:
                raise RuntimeError("outbox not available")
            return env.audit_allowed

        def record(session, event):
            if getattr(session, "is_probe", False):   # the preflight's schema probe: validates, writes nothing
                validated(event)
                if "would_deny" in event and not env.audit_has_would_deny:
                    raise ValueError("invalid security audit event: would_deny: Extra inputs are not permitted")
                return {"event_id": "probe"}
            env.tracing_calls += 1
            if env.record_raises:
                raise env.record_raises
            env.recorded.append((session, validated(event)))
            return {"event_id": event.get("event_id") or str(uuid.uuid4())}

        def record_autocommit(event):
            env.tracing_calls += 1
            if env.autocommit_raises:
                raise env.autocommit_raises
            env.denied.append(validated(event))
            return {"event_id": str(uuid.uuid4())}

        def tracing_module():
            method_names = {"security_audit_admission_allowed_local": allowed_local,
                            "security_audit_record": record,
                            "security_audit_record_autocommit": record_autocommit}
            if not env.has_audit_method:
                method_names.pop("security_audit_record")
            return types.SimpleNamespace(**method_names)

        def configuration_credential_facts(project_id, uuids):
            env.configuration_calls.append((project_id, list(uuids)))
            if env.configurations_raises:
                raise env.configurations_raises
            return {item: dict(env.configurations[(project_id, item)]) for item in uuids if (project_id, item) in env.configurations}

        def credential_use_facts(project_id, config_ids, grant_keys, ref_ids=None, personal_subject_ref=None,
                                 personal_user_id=None, grants_for=None, subject_grants=None):
            env.secrets_calls.append((project_id, list(config_ids), list(grant_keys), None if ref_ids is None else list(ref_ids)))
            env.__dict__.setdefault("grants_for_calls", []).append(None if grants_for is None else [tuple(k) for k in grants_for])
            env.__dict__.setdefault("subject_grant_calls", []).append(
                None if subject_grants is None else [tuple(k) for k in subject_grants])
            env.__dict__.setdefault("caller_calls", []).append((personal_subject_ref, personal_user_id))   # who it was read for
            if env.secrets_raises:
                raise env.secrets_raises
            references, grants, rank_of = {}, {}, {}
            for row in env.references:
                if row["project_id"] == project_id and row["state"] != "retired":
                    mine = row["ownership_class"] == "personal" and (
                        (personal_subject_ref is not None and row.get("custodian_subject_ref") == personal_subject_ref)
                        or (personal_user_id is not None and row.get("custodian_user_id") == personal_user_id))
                    # as secrets facts v3: the exact reference, else the caller's own personal one, else the shared
                    # one, else (so the class can be refused by name) someone else's personal one
                    rank = (4 if row["ref_id"] in (ref_ids or []) else 0 if row["configuration_id"] not in config_ids
                            else 3 if mine else 2 if row["ownership_class"] != "personal" else 1)
                    if rank and rank > rank_of.get(row["configuration_id"], 0):
                        rank_of[row["configuration_id"]] = rank
                        references[row["configuration_id"]] = {
                            key: row[key] for key in ("ref_id", "state", "generation", "configuration_generation",
                                                      "store_kind", "ownership_class", "revocation_epoch")}
                        references[row["configuration_id"]]["custodian_user_id"] = row.get("custodian_user_id")
                        references[row["configuration_id"]]["custodian_subject_ref"] = row.get("custodian_subject_ref")
                        # as the secrets plugin: every reference names its kind (#6756 step 4)
                        references[row["configuration_id"]]["auth_mode"] = row.get("auth_mode", "static_secret")
            asked = ["|".join(item) for item in grant_keys]
            for binding, toolkit, config_id, target, subject in (grants_for or ()):   # facts v4: the grant of the reference found
                found = references.get(config_id)
                if found is not None:
                    asked.append("|".join((str(binding), str(toolkit), found["ref_id"], target, subject)))
            for key in asked:
                grant = env.grants.get((project_id, key))
                if grant is not None and grant["state"] != "revoked":
                    grants[key] = dict(grant)
                    # as secrets facts v2: the kind follows the subject unless a test sets it (None = absent)
                    grants[key].setdefault("subject_kind", "mandate" if key.split("|")[-1].startswith("mandate:")
                                           else "user_delegation")
            result = {"references": references, "grants": grants}
            if subject_grants is not None:   # facts v5 (#7213): the active grants of a subject on a credential, any binding
                if env.facts_version < 5:
                    raise TypeError("credential_use_facts() got an unexpected keyword argument 'subject_grants'")
                held = {}
                for credential, subject in subject_grants:
                    if isinstance(credential, int):
                        found = references.get(credential)
                        if found is None:
                            continue
                        credential = found["ref_id"]
                    for (grant_project, key), grant in env.grants.items():
                        binding, toolkit, ref_id, _target, grant_subject = key.split("|")
                        if (grant_project, ref_id, grant_subject) == (project_id, str(credential), subject) \
                                and grant["state"] == "active":
                            held.setdefault(f"{credential}|{subject}", []).append({
                                **grant, "subject_kind": grant.get("subject_kind", "user_delegation"),
                                "agent_binding_ref": binding, "toolkit_instance_id": toolkit})
                result["subject_grants"] = held
            return result

        def configuration_secret_fields(types):
            env.secret_field_calls.append(list(types))
            if env.secret_fields_raises:
                raise env.secret_fields_raises
            return {name: list(env.secret_fields.get(name, ["token"])) for name in types if name not in env.unregistered_types}

        def release_credential_material(project_id, ref_id, generation, release_id, actor_ref, *, allow_validated=False,
                                        allow_pending=False):
            env.release_calls.append((project_id, ref_id, generation, release_id, actor_ref, allow_validated))
            env.__dict__.setdefault("pending_release_calls", []).append(allow_pending)
            if env.release_raises:
                raise env.release_raises
            if env.release_reply is not None:
                return env.release_reply
            row = next((r for r in env.references if r["ref_id"] == str(ref_id) and r["project_id"] == project_id), None)
            allowed = ("pending", "validated", "active") if allow_pending else ("validated", "active") if allow_validated else ("active",)
            if row is None or row["state"] not in allowed:
                return {"ok": False, "reason_code": "CREDENTIAL_REFERENCE_INACTIVE"}
            if row["generation"] != generation:
                return {"ok": False, "reason_code": "CREDENTIAL_GENERATION_MISMATCH"}
            if row.get("auth_mode") == "entra_delegated":
                return {"ok": True, "value": env.delegated_value(row, generation)}
            from pydantic import SecretStr
            fields = {path: SecretStr(value) for path, value in env.material.get(str(ref_id), {}).items()}
            return {"ok": True, "value": types.SimpleNamespace(fields=fields, generation=generation)}

        def release_credential_materials(project_id, items, release_id, actor_ref, *, allow_pending=False,
                                         allow_validated=False):
            env.batch_release_calls.append((project_id, [dict(item) for item in items], release_id, actor_ref))
            if env.release_raises:
                raise env.release_raises
            if env.batch_reply is not None:
                return env.batch_reply
            values = {}
            from pydantic import SecretStr
            for item in items:
                row = next((r for r in env.references if r["ref_id"] == str(item["ref_id"]) and r["project_id"] == project_id), None)
                allowed = (("pending", "validated", "active") if allow_pending else ("validated", "active")
                           if allow_validated else ("active",))
                if row is None or row["state"] not in allowed:
                    return {"ok": False, "reason_code": "CREDENTIAL_REFERENCE_INACTIVE", "ref_id": item["ref_id"]}
                if row["generation"] != item["generation"]:
                    return {"ok": False, "reason_code": "CREDENTIAL_GENERATION_MISMATCH", "ref_id": item["ref_id"]}
                if row.get("auth_mode") == "entra_delegated":   # a container: its descriptor, no store read
                    values[item["ref_id"]] = env.delegated_value(row, item["generation"])
                    continue
                fields = {path: SecretStr(value) for path, value in env.material.get(str(item["ref_id"]), {}).items()}
                values[item["ref_id"]] = types.SimpleNamespace(fields=fields, generation=item["generation"])
            return {"ok": True, "values": values}

        def revoke_binding_grants(session, project_id, binding_id, actor, reason="BINDING_RETIRED"):
            # as the secrets plugin (#7228): the binding's live grants revoked in the caller's transaction
            env.revoked_binding_grants.append((project_id, str(binding_id), actor, reason))
            revoked = 0
            for (pid, key), grant in env.grants.items():
                if pid == project_id and key.split("|")[0] == str(binding_id) and grant.get("state") in (
                        "pending_approval", "active", "suspended"):
                    grant["state"], revoked = "revoked", revoked + 1
            return revoked

        def modules():
            secrets = types.SimpleNamespace(credential_use_facts=credential_use_facts,
                                            credential_facts_version=lambda: env.facts_version,
                                            release_credential_material=release_credential_material,
                                            revoke_binding_grants=revoke_binding_grants)
            if env.batch_store:
                secrets.release_credential_materials = release_credential_materials
            for name, method in env.secrets_extra.items():   # more of the secrets plugin, per test (#7131)
                setattr(secrets, name, method)
            return {
                "tracing": tracing_module(),
                "configurations": types.SimpleNamespace(configuration_credential_facts=configuration_credential_facts,
                                                        configuration_secret_fields=configuration_secret_fields),
                "secrets": secrets,
            }

        def for_module(name):
            if name in env.missing_modules:
                return types.SimpleNamespace(module=None)
            return types.SimpleNamespace(module=modules()[name])

        tools.this.for_module = for_module

        def get_user_permissions(user_id, mode, project_id):
            env.permission_calls.append((user_id, mode, project_id))
            if env.permissions_raise:
                raise env.permissions_raise
            return set(env.permissions.get(user_id, set()))

        tools.auth.get_user_permissions = get_user_permissions

        def get_user_by_idp_subject(issuer, tid, oid):
            if env.idp_raises:
                raise env.idp_raises
            user = env.idp_links.get((issuer, tid, oid))
            return dict(user) if user is not None else None

        tools.auth.get_user_by_idp_subject = get_user_by_idp_subject

        def token_scope(token_id):
            env.token_scope_calls.append(token_id)
            if env.token_scope_raises:
                raise env.token_scope_raises
            scope = env.token_scopes.get(token_id)
            return None if scope is None else dict(scope)

        tools.auth.token_scope = token_scope

        def get_user(user_id):
            if user_id not in env.user_rows:
                raise RuntimeError("No such user found")
            return dict(env.user_rows[user_id])

        tools.auth.get_user = get_user

        def find_schema(tool_type, project_id, user_id, status=None):
            env.schema_calls.append((tool_type, project_id, user_id))
            if env.schema_degraded and status is not None:
                status["degraded"] = True
            return env.schemas.get(tool_type), bool(env.schemas.get(tool_type)) and tool_type not in env.static_types

        application_tools.find_toolkit_schema_by_type_everywhere = find_schema

        def digest_for_version(session, version_id, loaded=None):  # pylint: disable=W0613
            env.digest_calls += 1
            if version_id not in env.digests:
                raise ns.digest.DigestError("VERSION_NOT_FOUND", "no such version")
            return env.digests[version_id]

        ns.adm.digest_for_version = digest_for_version
        ns.binding_admin.digest_for_version = digest_for_version
        ns.binding_queries.digest_for_version = digest_for_version

        def digests_for_versions(session, version_ids):  # pylint: disable=W0613
            wanted = set(version_ids)
            env.digest_calls += len(wanted)   # one per distinct version, as the batched read does
            return {version_id: env.digests.get(version_id) for version_id in wanted}

        ns.binding_queries.digests_for_versions = digests_for_versions
        ns.real_digests_for_versions = ns.digest.digests_for_versions

        def digest_inputs_for_version(session, version_id, loaded=None):  # pylint: disable=W0613
            if version_id not in env.digest_inputs:
                raise ns.digest.DigestError("VERSION_NOT_FOUND", "no such version")
            return env.digest_inputs[version_id]

        ns.binding_queries.digest_inputs_for_version = digest_inputs_for_version

        def list_users(user_ids):
            env.list_users_calls.append(list(user_ids))
            if env.list_users_raises:
                raise env.list_users_raises
            rows = []
            known = getattr(ns, "users", None) or {}  # the governance-settings tests keep user dicts on ns.users
            for uid in user_ids:
                if uid in env.users:
                    rows.append({"id": uid, "email": env.users[uid], "name": "n"})
                else:
                    rows.extend(dict(u) for u in known.values() if u.get("id") == uid)
            return rows

        tools.auth.list_users = list_users

    ns.install_fakes = install_fakes
    env = Env(ns, tmp_path)
    install_fakes(env)
    ns.env = env
    return ns
