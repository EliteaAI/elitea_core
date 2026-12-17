"""EL-6931 - single-chat export/import uses BACKUP_ENCRYPTION_KEY, falling back to SECRETS_MASTER_KEY.

Loads utils/chat_crypto.py against the shared plugin's artifact_crypto and a
switchable tools.config, so the real envelope encrypts and decrypts.

Run via:
    python tests/run_tests.py unit/test_6931_chat_export_backup_key.py -v
"""
import importlib.util
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
PKG = 'elitea_core_6931_chat'

MASTER_A = 'master-key-of-environment-a-0000000000'
MASTER_B = 'master-key-of-environment-b-1111111111'
BACKUP_K1 = 'shared-backup-key-one-aaaaaaaaaaaaaaaaaaaa'
BACKUP_K2 = 'shared-backup-key-two-bbbbbbbbbbbbbbbbbbbb'
SHORT_KEY = 'too-short'
PAYLOAD = b'{"conversation": {"name": "chat"}, "messages": []}' * 100


def _find_artifact_crypto():
    for directory in (PLUGIN_ROOT, *PLUGIN_ROOT.parents):
        candidate = directory / 'shared' / 'tools' / 'artifact_crypto.py'
        if candidate.is_file():
            try:
                import cryptography  # noqa: F401  pylint: disable=C0415,W0611
            except ImportError:
                return None
            return candidate
    return None


ARTIFACT_CRYPTO_PATH = _find_artifact_crypto()
pytestmark = pytest.mark.skipif(ARTIFACT_CRYPTO_PATH is None, reason='shared plugin or cryptography not available')


def setup(master=None, backup=None, previous=None):
    return types.SimpleNamespace(
        SECRETS_MASTER_KEY=master, BACKUP_ENCRYPTION_KEY=backup, BACKUP_ENCRYPTION_KEY_PREVIOUS=previous,
    )


@pytest.fixture()
def chat(monkeypatch):
    pylon_tools = types.ModuleType('pylon.core.tools')
    pylon_tools.log = types.SimpleNamespace(**{k: (lambda *a, **kw: None) for k in ('info', 'warning', 'error', 'exception')})
    tools = types.ModuleType('tools')
    tools.config = setup()
    for name, module in (('pylon', types.ModuleType('pylon')), ('pylon.core', types.ModuleType('pylon.core')),
                         ('pylon.core.tools', pylon_tools), ('tools', tools)):
        monkeypatch.setitem(sys.modules, name, module)
    spec = importlib.util.spec_from_file_location('tools.artifact_crypto', ARTIFACT_CRYPTO_PATH)
    artifact_crypto = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, artifact_crypto)
    spec.loader.exec_module(artifact_crypto)
    tools.artifact_crypto = artifact_crypto
    spec = importlib.util.spec_from_file_location(f'{PKG}.chat_crypto', PLUGIN_ROOT / 'utils' / 'chat_crypto.py')
    chat_crypto = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, chat_crypto)
    spec.loader.exec_module(chat_crypto)

    def use(config):
        tools.config = config

    return types.SimpleNamespace(cc=chat_crypto, ac=artifact_crypto, use=use)


def export(chat):
    key = chat.cc.chat_master_key()
    return b''.join(chat.cc.CHAT_ENVELOPE.iter_encrypt(iter([PAYLOAD]), key)), key


def import_(chat, data):
    key = chat.cc.chat_import_key(data[:16384])
    return b''.join(chat.cc.CHAT_ENVELOPE.iter_decrypt(iter([data]), key))


def test_without_backup_key_chats_use_the_master_key(chat):
    chat.use(setup(master=MASTER_A))
    data, key = export(chat)
    assert key == MASTER_A.encode()
    assert import_(chat, data) == PAYLOAD


def test_chat_export_uses_the_backup_key(chat):
    chat.use(setup(master=MASTER_A, backup=BACKUP_K1))
    data, key = export(chat)
    assert key == BACKUP_K1.encode()
    assert chat.cc.CHAT_ENVELOPE.header_key_id(data[:16384]) != chat.cc.CHAT_ENVELOPE.key_id(MASTER_A.encode())


def test_chat_imports_on_another_setup_sharing_the_backup_key(chat):
    chat.use(setup(master=MASTER_A, backup=BACKUP_K1))
    data, _ = export(chat)
    chat.use(setup(master=MASTER_B, backup=BACKUP_K1))
    assert import_(chat, data) == PAYLOAD


def test_chat_exported_before_the_backup_key_still_imports(chat):
    chat.use(setup(master=MASTER_A))
    data, _ = export(chat)
    chat.use(setup(master=MASTER_A, backup=BACKUP_K1))
    assert import_(chat, data) == PAYLOAD


def test_chat_of_the_previous_backup_key_imports_after_rotation(chat):
    chat.use(setup(master=MASTER_A, backup=BACKUP_K1))
    data, _ = export(chat)
    chat.use(setup(master=MASTER_A, backup=BACKUP_K2, previous=BACKUP_K1))
    assert import_(chat, data) == PAYLOAD


def test_chat_of_an_unknown_key_is_refused_as_another_setup(chat):
    chat.use(setup(master=MASTER_A, backup=BACKUP_K1))
    data, _ = export(chat)
    chat.use(setup(master=MASTER_B, backup=BACKUP_K2))
    with pytest.raises(chat.cc.EnvelopeKeyMismatch):
        chat.cc.chat_import_key(data[:16384])


def test_short_backup_key_refuses_chat_export(chat):
    chat.use(setup(master=MASTER_A, backup=SHORT_KEY))
    with pytest.raises(chat.cc.BackupKeyError):
        chat.cc.chat_master_key()


def test_chat_and_backup_envelopes_stay_separate(chat):
    chat.use(setup(master=MASTER_A, backup=BACKUP_K1))
    data, _ = export(chat)
    backup_envelope = chat.ac.Envelope(b'ELITEA-BACKUP-ENC/1', b'elitea-project-backup/v1/aes-256-gcm',
                                       b'elitea-project-backup/v1/key-id', 'backup')
    assert not backup_envelope.is_encrypted(data[:32])


def test_older_shared_plugin_keeps_the_master_key(chat, monkeypatch):
    for name in ('export_key', 'restore_keys', 'BackupKeyError'):
        monkeypatch.delattr(chat.ac, name)
    monkeypatch.delattr(chat.ac.Envelope, 'select_key')
    chat.use(setup(master=MASTER_A, backup=BACKUP_K1))
    assert chat.cc.chat_master_key() == MASTER_A.encode()
    assert chat.cc.chat_import_key(b'') == MASTER_A.encode()
