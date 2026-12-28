""" Encryption envelope for chat export / import files

Exported chats are wrapped in the shared AES-256-GCM envelope keyed from
BACKUP_ENCRYPTION_KEY (SECRETS_MASTER_KEY when unset), so only files produced
by a setup sharing that key (and untouched since) can be imported. The magic and HKDF info strings are part of the file format
and differ from project backups, so one can never be accepted as the other.
"""

from tools import artifact_crypto  # pylint: disable=E0401

CHAT_ENVELOPE_MAGIC = b"ELITEA-CHAT-ENC/1"
CHAT_ENVELOPE = artifact_crypto.Envelope(
    CHAT_ENVELOPE_MAGIC,
    b"elitea-chat-export/v1/aes-256-gcm",
    b"elitea-chat-export/v1/key-id",
    "chat export",
)
ENVELOPE_SUFFIX = artifact_crypto.ENVELOPE_SUFFIX
ENVELOPE_MIMETYPE = artifact_crypto.ENVELOPE_MIMETYPE
READ_CHUNK_SIZE = artifact_crypto.FRAME_SIZE

EnvelopeKeyMismatch = artifact_crypto.EnvelopeKeyMismatch
EnvelopeIntegrityError = artifact_crypto.EnvelopeIntegrityError


BackupKeyError = getattr(artifact_crypto, "BackupKeyError", ValueError)


def chat_master_key():
    """ The key chat exports are encrypted with: the backup key, else the master key """
    export_key = getattr(artifact_crypto, "export_key", None)
    if export_key is None:  # shared plugin older than EL-6931
        return artifact_crypto.configured_master_key()
    return export_key()


def chat_import_key(head):
    """ The configured key an exported chat was encrypted with, read from its header """
    select_key = getattr(CHAT_ENVELOPE, "select_key", None)
    if select_key is None:  # shared plugin older than EL-6931
        key = artifact_crypto.configured_master_key()
        if key is None:
            raise ValueError("no encryption key is configured")
        return key
    return select_key(head)


def iter_file_chunks(file_obj, chunk_size=READ_CHUNK_SIZE):
    file_obj.seek(0)
    while True:
        chunk = file_obj.read(chunk_size)
        if not chunk:
            break
        yield chunk
