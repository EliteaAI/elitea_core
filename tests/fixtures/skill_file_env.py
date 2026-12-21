"""#7185 harness: the real skill file modules over an in-memory session and an in-memory MinioClient.

The session evaluates query predicates in Python, one session per project schema. The MinioClient keeps objects in
a dict keyed by ``(bucket name with its project prefix, key)``, so a test can see which project's bucket holds what.
"""
import contextlib
import datetime
import re
import importlib.util
import pathlib
import sys
import types
from typing import Annotated
from unittest import mock

from pydantic import AfterValidator, BaseModel, Field

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
SKILL_NAME_RE = re.compile(r'^[a-z0-9]+(-[a-z0-9]+)*$')
PKG = 'plugins.elitea_core'
BUCKET = 'skill-files'


class Predicate:
    def __init__(self, test):
        self.test = test

    def __invert__(self):
        return Predicate(lambda row: not self.test(row))


class JoinedRow:
    """A row of a joined query: each column reads the row of the model it belongs to."""

    def __init__(self, rows_by_model):
        self.rows_by_model = rows_by_model


class Column:
    def __init__(self, name):
        self.name = name
        self.owner = None

    def read(self, row):
        if isinstance(row, JoinedRow):
            row = row.rows_by_model[self.owner]
        return getattr(row, self.name)

    def __getitem__(self, key):
        return JsonText(self, key)

    def __eq__(self, other):
        if isinstance(other, Column):
            return Predicate(lambda row: self.read(row) == other.read(row))
        return Predicate(lambda row: self.read(row) == other)

    def __ne__(self, other):
        return Predicate(lambda row: self.read(row) != other)

    def in_(self, values):
        wanted = list(values)
        return Predicate(lambda row: self.read(row) in wanted)

    def asc(self):
        return self

    def desc(self):
        descending = Column(self.name)
        descending.owner, descending.descending = self.owner, True
        return descending

    def __hash__(self):
        return id(self)


class JsonText(Column):
    """``column['key'].astext``: the key's value as Postgres renders it as text, None when absent."""

    def __init__(self, column, key):
        super().__init__(key)
        self.column, self.owner = column, column.owner

    @property
    def astext(self):
        return self

    def read(self, row):
        value = (self.column.read(row) or {}).get(self.name)
        return None if value is None else str(value)


class Lower:
    def __init__(self, column):
        self.column = column

    def __eq__(self, other):
        return Predicate(lambda row: getattr(row, self.column.name).lower() == other)


class Row(tuple):
    """A one-column result: unpacks like a SQLAlchemy row and answers the column name as an attribute."""

    def __new__(cls, name, value):
        row = super().__new__(cls, (value,))
        row.column_name = name
        return row

    def __getattr__(self, name):
        if name == getattr(self, 'column_name', None):
            return self[0]
        raise AttributeError(name)


class FakeQuery:
    def __init__(self, session, model, target, predicates=(), order=(), distinct=False, for_update=False,
                 joins=()):
        self.session, self.model, self.target = session, model, target
        self.predicates, self.order, self.is_distinct = predicates, order, distinct
        self.for_update, self.joins = for_update, joins

    def _copy(self, **changes):
        values = {'predicates': self.predicates, 'order': self.order, 'distinct': self.is_distinct,
                  'for_update': self.for_update, 'joins': self.joins, **changes}
        return FakeQuery(self.session, self.model, self.target, **values)

    def join(self, model, on):
        return self._copy(joins=self.joins + ((model, on),))

    def with_for_update(self):
        return self._copy(for_update=True)

    def filter(self, *predicates):
        return self._copy(predicates=self.predicates + predicates)

    def order_by(self, *columns):
        return self._copy(order=columns)

    def distinct(self):
        return self._copy(distinct=True)

    def options(self, *args):
        return self

    def _join_rows(self):
        rows = self.session.rows[self.model]
        for model, on in self.joins:
            rows = [
                JoinedRow({**getattr(row, 'rows_by_model', {self.model: row}), model: joined})
                for row in rows for joined in self.session.rows[model]
            ]
            rows = [row for row in rows if on.test(row)]
        return rows

    def _rows(self):
        rows = [row for row in self._join_rows() if all(p.test(row) for p in self.predicates)]
        if self.for_update:
            self.session.locked_rows.extend(rows)
        for column in reversed(self.order):
            rows.sort(key=column.read, reverse=getattr(column, 'descending', False))
        return rows

    def _results(self):
        if isinstance(self.target, type):
            return [getattr(row, 'rows_by_model', {self.model: row})[self.model] for row in self._rows()]
        if isinstance(self.target, tuple):
            return [tuple(column.read(row) for column in self.target) for row in self._rows()]
        results = [Row(self.target.name, self.target.read(row)) for row in self._rows()]
        if self.is_distinct:
            results = list(dict.fromkeys(results))
        return results

    def first(self):
        results = self._results()
        return results[0] if results else None

    def get(self, row_id):
        return next((row for row in self.session.rows[self.model] if row.id == row_id), None)

    def all(self):
        return self._results()

    def count(self):
        return len(self._rows())

    def delete(self, synchronize_session=False):
        rows = self._rows()
        for row in rows:
            self.session.rows[self.model].remove(row)
        return len(rows)


def _model(name, columns):
    cls = type(name, (), {})
    for column in columns:
        col = Column(column)
        col.owner = cls
        setattr(cls, column, col)
    return cls


FakeSkill = _model('Skill', ['id', 'owner_id', 'shared_owner_id', 'shared_id'])
FakeSkillVersion = _model('SkillVersion', ['id', 'skill_id', 'name', 'status', 'created_at', 'tags', 'meta'])
FakeSkillVersionFile = _model('SkillVersionFile', ['id', 'skill_version_id', 'path', 'sha256', 'size'])
FakeEntitySkillMapping = _model(
    'EntitySkillMapping', ['skill_version_id', 'skill_id', 'entity_version_id', 'entity_type'],
)
FakeApplication = _model('Application', ['id', 'name'])
FakeApplicationVersion = _model('ApplicationVersion', ['id', 'application_id', 'name', 'status'])


class FakeSession:
    """One project schema's rows; the advisory locks it holds live in ``locks``, shared by every session of a
    test and dropped when its transaction ends."""
    locks = {}

    def __init__(self, project_id):
        self.project_id = project_id
        self.rows = {
            FakeSkill: [], FakeSkillVersion: [], FakeSkillVersionFile: [], FakeEntitySkillMapping: [],
            FakeApplication: [], FakeApplicationVersion: [],
        }
        self.next_id = 100
        self.commits = 0
        self.locked_rows = []
        self.file_reads = []

    def execute(self, statement, params):
        holders = self.locks.setdefault(params['project_id'], set())
        granted = 'pg_try_advisory_xact_lock' not in statement or holders <= {self}
        if granted:
            holders.add(self)
        return types.SimpleNamespace(scalar=lambda: granted)

    def end_transaction(self):
        for holders in self.locks.values():
            holders.discard(self)

    def query(self, target, *more_targets):
        model = target if isinstance(target, type) else target.owner
        return FakeQuery(self, model, (target, *more_targets) if more_targets else target)

    def add(self, row):
        row.session = self
        if getattr(row, 'id', None) is None:
            row.id = self.next_id
            self.next_id += 1
        if row not in self.rows[type(row)]:
            self.rows[type(row)].append(row)

    def delete(self, row):
        self.rows[type(row)].remove(row)
        if type(row) is FakeSkill:
            for version in [v for v in self.rows[FakeSkillVersion] if v.skill_id == row.id]:
                self.delete(version)
        if type(row) is FakeSkillVersion:
            self.rows[FakeSkillVersionFile] = [
                f for f in self.rows[FakeSkillVersionFile] if f.skill_version_id != row.id]

    def flush(self):
        pass

    def commit(self):
        self.commits += 1
        self.end_transaction()

    def rollback(self):
        self.end_transaction()

    def close(self):
        self.end_transaction()


def _init_version(self, id=None, skill_id=3, name='base', status='draft', instructions='Body.',
                  meta=None, run_settings=None, author_id=1, created_at=None):
    self.id, self.skill_id, self.name, self.status = id, skill_id, name, status
    self.instructions, self.meta, self.run_settings, self.author_id = instructions, meta or {}, run_settings, author_id
    self.created_at = created_at or datetime.datetime(2026, 1, 1)
    self.tags = []


def _version_files(self):
    self.session.file_reads.append((self.id, self in self.session.locked_rows))
    return sorted(
        (f for f in self.session.rows[FakeSkillVersionFile] if f.skill_version_id == self.id),
        key=lambda f: f.path,
    )


def _init_file(self, skill_version_id=None, path=None, size=None, sha256=None, content_type=None, is_text=None):
    self.id = None
    self.skill_version_id, self.path, self.size, self.sha256 = skill_version_id, path, size, sha256
    self.content_type, self.is_text = content_type, is_text
    self.created_at = datetime.datetime(2026, 2, 2)


def _init_skill(self, id=3, owner_id=7, meta=None, name='forms', description='Fill forms.', author_id=1):
    self.id, self.owner_id, self.meta, self.name, self.description = id, owner_id, meta or {}, name, description
    self.author_id, self.shared_owner_id, self.shared_id = author_id, None, None


def _skill_versions(self):
    return [v for v in self.session.rows[FakeSkillVersion] if v.skill_id == self.id]


def _init_mapping(self, skill_version_id, skill_id=3, entity_version_id=None, entity_type='agent'):
    self.id, self.skill_version_id, self.skill_id = None, skill_version_id, skill_id
    self.entity_version_id, self.entity_type = entity_version_id, entity_type


def _init_application(self, id=None, name='agent'):
    self.id, self.name = id, name


def _init_application_version(self, id=None, application_id=None, name='base', status='draft'):
    self.id, self.application_id, self.name, self.status = id, application_id, name, status


FakeSkillVersion.__init__ = _init_version
FakeSkillVersion.files = property(_version_files)
FakeSkillVersionFile.__init__ = _init_file
FakeSkill.__init__ = _init_skill
FakeSkill.versions = property(_skill_versions)
FakeEntitySkillMapping.__init__ = _init_mapping
FakeApplication.__init__ = _init_application
FakeApplicationVersion.__init__ = _init_application_version


class Storage:
    """Every bucket and object the fake MinioClient instances of one test share."""

    def __init__(self):
        self.buckets = {}
        self.objects = {}
        self.modified = {}
        self.clients = []
        self.bucket_listings = 0
        self.lifecycle_reads = 0
        self.broken_reads = False
        self.broken_deletes = False

    def keys(self, project_id):
        """The keys of a project's skill-files bucket."""
        return sorted(key for bucket, key in self.objects if bucket == f'p--{project_id}.{BUCKET}')


class StorageClientError(Exception):
    """The shape of botocore's ClientError: the S3 error code under ``response['Error']['Code']``."""

    def __init__(self, code):
        super().__init__(code)
        self.response = {'Error': {'Code': code}}


class FakeMinioClient:
    storage = None

    def __init__(self, project_id):
        self.project_id = project_id
        self.storage.clients.append(project_id)

    @classmethod
    def from_project_id(cls, project_id, **kwargs):
        return cls(project_id)

    @property
    def bucket_prefix(self):
        return f'p--{self.project_id}.'

    def format_bucket_name(self, bucket):
        return bucket if bucket.startswith(self.bucket_prefix) else f'{self.bucket_prefix}{bucket}'

    def list_bucket(self):
        self.storage.bucket_listings += 1
        return [name[len(self.bucket_prefix):] for name in self.storage.buckets if name.startswith(self.bucket_prefix)]

    def bucket_exists(self, bucket):
        return bucket in self.list_bucket()

    def get_bucket_lifecycle(self, bucket):
        self.storage.lifecycle_reads += 1
        days = self.storage.buckets[self.format_bucket_name(bucket)]['retention_days']
        return {'Rules': [{'Expiration': {'Days': days}}]} if days else {}

    def _load_meta(self, bucket):
        days = self.storage.buckets[self.format_bucket_name(bucket)]['retention_days']
        return {'lifecycle': days} if days else {}

    def _save_meta(self, bucket, meta):
        self.storage.buckets[self.format_bucket_name(bucket)]['retention_days'] = meta.get('lifecycle')

    def create_bucket(self, bucket, bucket_type=None, retention_days=None):
        self.storage.buckets[self.format_bucket_name(bucket)] = {'type': bucket_type, 'retention_days': retention_days}

    def _require_bucket(self, name):
        if name not in self.storage.buckets:
            raise RuntimeError(f'NoSuchBucket: {name}')

    def is_file_exist(self, bucket, file_name):
        self._require_bucket(bucket)
        return (bucket, file_name) in self.storage.objects

    def upload_file(self, bucket, file_obj, file_name):
        name = self.format_bucket_name(bucket)
        assert name in self.storage.buckets, f'upload into missing bucket {name}'
        self.storage.objects[(name, file_name)] = file_obj
        self.storage.modified[(name, file_name)] = '2026-01-01T00:00:00+00:00'

    def get_file_size(self, bucket, filename):
        return len(self.storage.objects.get((self.format_bucket_name(bucket), filename), b''))

    def download_file(self, bucket, file_name, project_id=None):
        if self.storage.broken_reads:
            raise RuntimeError('storage unavailable')
        name = self.format_bucket_name(bucket)
        if name not in self.storage.buckets:
            raise StorageClientError('NoSuchBucket')
        if (name, file_name) not in self.storage.objects:
            raise StorageClientError('NoSuchKey')
        return self.storage.objects[(name, file_name)]

    def remove_file(self, bucket, file_name):
        if self.storage.broken_deletes:
            raise RuntimeError('storage unavailable')
        del self.storage.objects[(self.format_bucket_name(bucket), file_name)]

    def list_files(self, bucket, next_continuation_token=None):
        name = self.format_bucket_name(bucket)
        self._require_bucket(name)
        return [
            {'name': key, 'size': len(data), 'modified': self.storage.modified[(bucket_name, key)]}
            for (bucket_name, key), data in self.storage.objects.items() if bucket_name == name
        ]


class Access:
    """Who may read what, as the copy check asks it: by default every user holds the skill read permission in every
    project and no folder is restricted. ``non_members`` holds ``(user, project)`` pairs without the permission
    (outsiders, removed members); ``restricted`` holds ``(user, project, skill)`` folder exclusions."""
    READ = 'models.applications.skills.details'

    def __init__(self):
        self.public_project_id = 1
        self.non_members = set()
        self.restricted = set()
        self.permission_lookups = []

    def get_user_permissions(self, user_id, mode=None, project_id=None):
        self.permission_lookups.append((user_id, mode, project_id))
        return [] if (user_id, project_id) in self.non_members else [self.READ]

    def resolve_entity_access(self, project_id, entity_type, entity_id, user_id=None):
        return 'no_access' if (user_id, project_id, entity_id) in self.restricted else 'full'


def validate_skill_name(value):
    """The Agent Skills name rule of ``models/pd/skill.py``: 64 chars, lowercase letters, digits and single hyphens."""
    if len(value) > 64 or not SKILL_NAME_RE.match(value):
        raise ValueError('not a skill name')
    return value


class SkillCreateModel(BaseModel):
    """The name and description rules of ``models/pd/skill.py``'s create model."""
    name: Annotated[str, AfterValidator(validate_skill_name)] = Field(min_length=1, max_length=64)
    description: str = Field(min_length=1, max_length=2304)


class SkillEntityTypes:
    agent = 'agent'


class PublishStatus:
    draft = 'draft'
    published = 'published'
    embedded = 'embedded'


class VersionDetail:
    """Stands in for ``SkillVersionDetailModel``: what create_skill_version returns is the new version's id and name."""

    @classmethod
    def model_validate(cls, version):
        return types.SimpleNamespace(model_dump=lambda mode=None: {'id': version.id, 'name': version.name})


class AnyModule(types.ModuleType):
    """Answers every `from x import name` so a module imports without its collaborators."""

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return mock.MagicMock(name=f'{self.__name__}.{name}')


class StubEverythingElse:
    """A meta path finder that answers any other module of the plugin package with an ``AnyModule``, so a module
    with many collaborators loads with only the ones a test cares about made real."""

    def find_spec(self, fullname, path=None, target=None):
        if not fullname.startswith(f'{PKG}.'):
            return None
        return importlib.util.spec_from_loader(fullname, self)

    def create_module(self, spec):
        return AnyModule(spec.name)

    def exec_module(self, module):
        pass


def stub_everything_else(monkeypatch):
    monkeypatch.setattr(sys, 'meta_path', [*sys.meta_path, StubEverythingElse()])


def load(monkeypatch, relative_path, module_name):
    spec = importlib.util.spec_from_file_location(module_name, PLUGIN_ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


def install(monkeypatch, limits: dict):
    """Load the real store, skill_utils, skill_files and skill_export_import over the fakes, after setting aside
    whatever plugin modules earlier tests left behind (monkeypatch puts them back)."""
    for name in [name for name in sys.modules if name == 'plugins' or name.startswith(f'{PKG}')]:
        monkeypatch.delitem(sys.modules, name)
    storage = Storage()
    access = Access()
    FakeMinioClient.storage = storage
    FakeSession.locks = {}
    sessions = {}

    def session_of(project_id):
        return sessions.setdefault(project_id, FakeSession(project_id))

    @contextlib.contextmanager
    def get_session(project_id):
        session = session_of(project_id)
        try:
            yield session
        finally:
            session.end_transaction()

    for name in (
        'pylon', 'pylon.core', 'pylon.core.tools',
        f'{PKG}.utils.authors', f'{PKG}.utils.utils', f'{PKG}.utils.like_utils',
        f'{PKG}.utils.folder_access', f'{PKG}.utils.skill_run_settings',
        f'{PKG}.models.all', f'{PKG}.models.enums.events',
        f'{PKG}.models.pd.skill', f'{PKG}.models.pd.skill_version', f'{PKG}.models.pd.skill_run_settings',
    ):
        monkeypatch.setitem(sys.modules, name, AnyModule(name))
    for name in ('plugins', PKG, f'{PKG}.utils', f'{PKG}.models', f'{PKG}.models.enums', f'{PKG}.models.pd'):
        package = types.ModuleType(name)
        package.__path__ = []
        monkeypatch.setitem(sys.modules, name, package)

    sqlalchemy = types.ModuleType('sqlalchemy')
    sqlalchemy.func = types.SimpleNamespace(lower=Lower)
    sqlalchemy.text = lambda statement: statement
    for name in ('or_', 'asc', 'desc', 'and_', 'distinct'):
        setattr(sqlalchemy, name, lambda *a, **k: None)
    sqlalchemy_orm = types.ModuleType('sqlalchemy.orm')
    sqlalchemy_orm.selectinload = lambda *a, **k: types.SimpleNamespace(selectinload=lambda *a, **k: None)
    sqlalchemy_orm.joinedload = sqlalchemy_orm.selectinload
    sqlalchemy_exc = types.ModuleType('sqlalchemy.exc')
    sqlalchemy_exc.IntegrityError = type('IntegrityError', (Exception,), {})
    sqlalchemy.exc, sqlalchemy.orm = sqlalchemy_exc, sqlalchemy_orm
    monkeypatch.setitem(sys.modules, 'sqlalchemy', sqlalchemy)
    monkeypatch.setitem(sys.modules, 'sqlalchemy.orm', sqlalchemy_orm)
    monkeypatch.setitem(sys.modules, 'sqlalchemy.exc', sqlalchemy_exc)

    tools = types.ModuleType('tools')
    tools.serialize = lambda model: model.model_dump(mode='json')
    tools.db = types.SimpleNamespace(get_session=get_session, with_project_schema_session=get_session)
    tools.auth = types.SimpleNamespace(current_user=lambda: {'id': 1}, get_user_permissions=access.get_user_permissions)
    tools.config = types.SimpleNamespace(DEFAULT_MODE='default')
    tools.this = types.SimpleNamespace(descriptor=types.SimpleNamespace(config={'skills': limits}))
    tools.rpc_tools = mock.MagicMock()
    tools.context = mock.MagicMock()
    tools.MinioClient = FakeMinioClient
    monkeypatch.setitem(sys.modules, 'tools', tools)

    models_skill = types.ModuleType(f'{PKG}.models.skill')
    models_skill.Skill, models_skill.SkillVersion = FakeSkill, FakeSkillVersion
    models_skill.SkillVersionFile = FakeSkillVersionFile
    models_skill.EntitySkillMapping = FakeEntitySkillMapping
    monkeypatch.setitem(sys.modules, models_skill.__name__, models_skill)
    sys.modules[f'{PKG}.models.pd.skill_version'].SkillVersionDetailModel = VersionDetail
    sys.modules[f'{PKG}.models.pd.skill'].validate_skill_name = validate_skill_name
    sys.modules[f'{PKG}.models.pd.skill'].RESERVED_NAME_WORDS = ('claude', 'anthropic')
    sys.modules[f'{PKG}.models.pd.skill'].SkillCreateModel = SkillCreateModel
    enums = AnyModule(f'{PKG}.models.enums.all')
    enums.PublishStatus = PublishStatus
    monkeypatch.setitem(sys.modules, enums.__name__, enums)
    export_utils = types.ModuleType(f'{PKG}.utils.export_import_utils')
    export_utils.slugify = lambda text: text.lower().strip().replace(' ', '-')[:50]
    monkeypatch.setitem(sys.modules, export_utils.__name__, export_utils)

    load(monkeypatch, 'models/pd/skill_file.py', f'{PKG}.models.pd.skill_file')
    load(monkeypatch, 'utils/skill_frontmatter.py', f'{PKG}.utils.skill_frontmatter')
    load(monkeypatch, 'utils/zip_safety.py', f'{PKG}.utils.zip_safety')
    load(monkeypatch, 'utils/platform_buckets.py', f'{PKG}.utils.platform_buckets')
    store = load(monkeypatch, 'utils/skill_file_store.py', f'{PKG}.utils.skill_file_store')
    skill_utils = load(monkeypatch, 'utils/skill_utils.py', f'{PKG}.utils.skill_utils')
    monkeypatch.setattr(skill_utils, 'Application', FakeApplication)
    monkeypatch.setattr(skill_utils, 'ApplicationVersion', FakeApplicationVersion)
    monkeypatch.setattr(skill_utils, 'SkillEntityTypes', SkillEntityTypes)
    skill_files = load(monkeypatch, 'utils/skill_files.py', f'{PKG}.utils.skill_files')
    monkeypatch.setattr(skill_files, 'resolve_entity_access', access.resolve_entity_access)
    monkeypatch.setattr(skill_files, 'get_public_project_id', lambda: access.public_project_id)
    skill_export = load(monkeypatch, 'utils/skill_export_import.py', f'{PKG}.utils.skill_export_import')
    return types.SimpleNamespace(
        store=store, utils=skill_utils, files=skill_files, export=skill_export, tools=tools,
        storage=storage, session_of=session_of, access=access,
    )
