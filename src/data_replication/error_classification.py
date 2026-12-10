"""
Classify failure messages into stable error codes.

The codes are persisted in the audit table (``error_code`` column) and drive
retry decisions: permanent codes are skipped by ``--retry-failed-only`` and are
never retried in-run by ``retry_with_logging``.

Patterns are ordered and the first match wins. Transient wording is checked
before not-found wording, so a message such as "[DELTA_CONCURRENT_APPEND] ...
table version 5 does not exist" is retryable, not permanent.
"""

import re
from typing import Optional

from .constants import (
    CATALOG_NOT_FOUND,
    CONCURRENT_MODIFICATION,
    PERMANENT_ERROR_CODES,
    PERMISSION_DENIED,
    PO_ENABLED_ON_TARGET,
    SCHEMA_NOT_FOUND,
    TABLE_OR_VIEW_NOT_FOUND,
    THROTTLED,
    TIMEOUT,
    UNKNOWN_ERROR,
    UNSUPPORTED_TYPE,
)

# "Source or target ... does not exist" and "Target table does not exist" are
# raised by this repo for the target side (recreated on retry), so they are not
# permanent even though they contain a not-found phrase.
_TARGET_SIDE_NOT_FOUND = re.compile(
    r"(?i)\bsource or target\b[^\n]{0,120}?\bdoes not exist\b"
    r"|\btarget\b[^\n]{0,120}?\bdoes not exist\b"
)

_PATTERNS = (
    (PO_ENABLED_ON_TARGET, re.compile(r"\bPO_ENABLED_ON_TARGET\b")),
    # Transient: retrying can succeed.
    (
        CONCURRENT_MODIFICATION,
        re.compile(
            r"DELTA_CONCURRENT\w*|Concurrent(?:Append|Delete|Update)\w*Exception"
            r"|CONCURRENT_(?:APPEND|DELETE|UPDATE)"
        ),
    ),
    (
        THROTTLED,
        re.compile(
            r"\bTOO_MANY_REQUESTS\b|\bRESOURCE_EXHAUSTED\b|\bTEMPORARILY_UNAVAILABLE\b"
            r"|\b429\b|(?i:\bthrottl\w*|rate limit)"
        ),
    ),
    (TIMEOUT, re.compile(r"\bTimeout\b|\bTIMEOUT\b|(?i:timed out)")),
    # Permanent: a missing object or a missing privilege. Anchored on
    # Databricks error classes and on this repo's own source-missing messages.
    (
        CATALOG_NOT_FOUND,
        re.compile(r"\bCATALOG_NOT_FOUND\b|\bCATALOG_DOES_NOT_EXIST\b"),
    ),
    (
        SCHEMA_NOT_FOUND,
        re.compile(r"\bSCHEMA_NOT_FOUND\b|\bSCHEMA_DOES_NOT_EXIST\b"),
    ),
    (
        TABLE_OR_VIEW_NOT_FOUND,
        re.compile(
            r"\bTABLE_OR_VIEW_NOT_FOUND\b|\bTABLE_DOES_NOT_EXIST\b"
            r"|\bSource table does not exist\b"
            r"|\bTable `[^`\n]+`(?:\.`[^`\n]+`)* does not exist\b"
        ),
    ),
    (
        PERMISSION_DENIED,
        re.compile(
            r"\bPERMISSION_DENIED\b|\bINSUFFICIENT_PERMISSIONS\b|\bPermissionDenied\b"
        ),
    ),
    (
        UNSUPPORTED_TYPE,
        re.compile(r"\bUNSUPPORTED_[A-Z_]+\b|(?i:\bunsupported (?:\w+ )?type\b)"),
    ),
)


def classify_error_code(message: Optional[str]) -> str:
    """Return the stable error code for a failure message (UNKNOWN if none match)."""
    if not message:
        return UNKNOWN_ERROR
    for code, pattern in _PATTERNS:
        if pattern.search(message):
            if code in PERMANENT_ERROR_CODES and _TARGET_SIDE_NOT_FOUND.search(message):
                # Target-side not-found: the retry recreates the target object.
                return UNKNOWN_ERROR
            return code
    return UNKNOWN_ERROR


def classify_exception(exc: BaseException) -> str:
    """Return the error code for an exception, using its class where that is decisive."""
    if type(exc).__name__ == "PermissionDenied":
        return PERMISSION_DENIED
    return classify_error_code(str(exc))


def is_permanent_error_code(code: Optional[str]) -> bool:
    """True for codes that will not succeed on retry."""
    return code in PERMANENT_ERROR_CODES


def is_permanent_exception(exc: BaseException) -> bool:
    """True when an exception is a permanent failure (not worth retrying)."""
    return is_permanent_error_code(classify_exception(exc))
