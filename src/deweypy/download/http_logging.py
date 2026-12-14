"""Keep download URLs out of `httpx` and `httpcore` logs.

httpx logs every request's URL at INFO ("HTTP Request: GET https://…"), and a
download link carries its secret in that URL. So, when this package is imported:

- `httpx` and `httpcore` log only warnings and above, unless the application has
  already set their level itself;
- every record they log, at any level, has its URLs cut down to the scheme and
  host, so turning their logging up doesn't print a secret either.
"""

from __future__ import annotations

import logging

from deweypy.download.links import redact_urls

HTTP_LOGGER_NAMES: tuple[str, ...] = (
    "httpx",
    "httpcore",
    "httpcore.connection",
    "httpcore.http11",
    "httpcore.http2",
    "httpcore.proxy",
    "httpcore.socks",
)


class RedactURLsFilter(logging.Filter):
    """Redact URLs in a record's message, so no handler ever formats one."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            message = record.getMessage()
        except Exception:
            message = str(record.msg)
        record.msg = redact_urls(message)
        record.args = None
        return True


_FILTER = RedactURLsFilter()


def keep_urls_out_of_http_logs() -> None:
    """Apply the rules in this module's docstring. Safe to call more than once."""
    for name in HTTP_LOGGER_NAMES:
        logger = logging.getLogger(name)
        if _FILTER not in logger.filters:
            logger.addFilter(_FILTER)
    for name in ("httpx", "httpcore"):
        logger = logging.getLogger(name)
        if logger.level == logging.NOTSET:
            logger.setLevel(logging.WARNING)
