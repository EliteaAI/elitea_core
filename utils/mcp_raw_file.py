"""#8053: a file an API tool returns reaches the MCP client as its original bytes.

The adapter used to decode every response as UTF-8 and parse it as JSON, which broke a ZIP or PNG, reformatted a
JSON file and turned an empty file into ``{}``. A response that carries ``Content-Disposition`` (what Flask's
``send_file`` always sets; a JSON API answer never does) is a file: it is kept as bytes and returned as a base64
resource plus one line of text (name, type, size, sha256).
"""
import base64
import hashlib
from dataclasses import dataclass
from urllib.parse import quote

from mcp import types

# Base64 grows the payload by a third and the whole answer is one JSON-RPC message, so the cap is on the original file.
MAX_FILE_BYTES = 5 * 1024 * 1024
DEFAULT_MIMETYPE = 'application/octet-stream'


@dataclass(frozen=True)
class RawFile:
    data: bytes
    mimetype: str
    name: str
    uri_path: str

    def __repr__(self):  # the bytes must not end up in a log line
        return f'RawFile(name={self.name!r}, mimetype={self.mimetype!r}, size={len(self.data)})'


def is_file_response(headers) -> bool:
    return any(str(k).lower() == 'content-disposition' for k, _ in headers)


def file_from_response(headers, body: bytes, path_info: str) -> RawFile:
    mimetype = next((str(v).split(';')[0].strip() for k, v in headers if str(k).lower() == 'content-type'), '')
    return RawFile(body, mimetype or DEFAULT_MIMETYPE, path_info.rstrip('/').rsplit('/', 1)[-1], path_info)


def too_large_error(raw: RawFile):
    """The refusal text for a file above the cap, or None. Never a truncated file."""
    if len(raw.data) <= MAX_FILE_BYTES:
        return None
    return (f"The file '{raw.name}' is {len(raw.data)} bytes, above the {MAX_FILE_BYTES} byte limit for downloads "
            "through MCP, so it was not returned. Download it over HTTP instead.")


def to_content(raw: RawFile) -> list:
    digest = hashlib.sha256(raw.data).hexdigest()
    summary = f"File '{raw.name}', {raw.mimetype}, {len(raw.data)} bytes, sha256 {digest}. The bytes are in the attached resource."
    resource = types.BlobResourceContents(
        uri='elitea-file:///' + quote(raw.uri_path.lstrip('/'), safe='/'),
        mimeType=raw.mimetype,
        blob=base64.b64encode(raw.data).decode('ascii'),
    )
    return [types.TextContent(type='text', text=summary), types.EmbeddedResource(type='resource', resource=resource)]
