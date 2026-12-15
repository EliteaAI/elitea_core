"""Personal data out of free text: e-mail addresses, phone numbers, card and IBAN-like numbers, IPs.

Secrets have their own patterns (``evaluation_masking``). This is for chat text that leaves its
chat: what Analyze with AI sends to the model, shows the admin, and proposes as a dataset case,
which another member may read. Pattern based, so a name written in prose is not caught; the
proposed case is still reviewed (and unticked) before it is saved.

Stdlib only.
"""

import re

PII_MASK = '[redacted]'

_PATTERNS = tuple(re.compile(p) for p in (
    # e-mail
    r'[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}',
    # IBAN-like: two letters, two digits, 11-30 alphanumerics (spaces allowed in groups of 4)
    r'\b[A-Z]{2}\d{2}(?:[ ]?[A-Z0-9]{4}){2,7}(?:[ ]?[A-Z0-9]{1,4})?\b',
    # card-like: 13-19 digits, optionally in groups
    r'\b(?:\d[ -]?){12,18}\d\b',
    # phone: + or a digit, then 8-15 digits with separators
    r'(?<![\w.])\+?\d[\d ()./-]{7,17}\d(?![\w.])',
    # IPv4
    r'\b(?:\d{1,3}\.){3}\d{1,3}\b',
))


def mask_pii(text):
    """``text`` with every match replaced by :data:`PII_MASK`; non-strings are returned as they are."""
    if not isinstance(text, str):
        return text
    for pattern in _PATTERNS:
        text = pattern.sub(PII_MASK, text)
    return text
