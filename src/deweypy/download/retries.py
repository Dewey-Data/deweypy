from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING

import httpx
from tenacity import (
    AsyncRetrying,
    Retrying,
    retry_if_exception,
    stop_after_attempt,
    wait_random_exponential,
)

from deweypy.download.links import describe_error

if TYPE_CHECKING:
    from tenacity import RetryCallState


# Exceptions that indicate a transient/retriable failure during downloads.
# These are network-level or protocol-level errors where retrying may succeed.
RETRYABLE_EXCEPTIONS: tuple[type[BaseException], ...] = (
    # httpx exceptions for connection and protocol issues.
    httpx.RemoteProtocolError,  # Includes ContentLengthError
    httpx.ReadTimeout,
    httpx.ConnectTimeout,
    httpx.ConnectError,
    httpx.ReadError,
    httpx.WriteError,
    httpx.PoolTimeout,
    # Also catch generic network errors that might bubble up.
    ConnectionError,
    TimeoutError,
)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429})
RETRYABLE_STATUS_CODE_MIN: int = 500


@dataclass(frozen=True, slots=True)
class RetryConfig:
    """Configuration for retry behavior.

    Attributes:
        max_attempts: Maximum number of attempts (including the initial attempt).
            Default is 10.
        base_delay_seconds: Base delay for exponential backoff. Default is 1.0.
        max_delay_seconds: Maximum delay between retries. Default is 120.0.
        retryable_exceptions: Tuple of exception types that should trigger a retry.
        max_retry_after_seconds: Longest `Retry-After` from the server to wait for.
            Default is 600.0 (10 minutes).
        max_total_wait_seconds: Most time to spend waiting between the attempts of
            one call, after which it gives up even if attempts remain. `None` means
            no limit. Default is 1800.0 (30 minutes).

    New fields go at the end, so configs built with positional arguments keep
    working.
    """

    max_attempts: int = 10
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 120.0
    retryable_exceptions: tuple[type[BaseException], ...] = RETRYABLE_EXCEPTIONS
    max_retry_after_seconds: float = 600.0
    max_total_wait_seconds: float | None = 1800.0

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            object.__setattr__(self, "max_attempts", 1)


# Default retry configuration.
DEFAULT_RETRY_CONFIG = RetryConfig()


def is_retryable_status_code(status_code: int) -> bool:
    return (
        status_code in RETRYABLE_STATUS_CODES
        or status_code >= RETRYABLE_STATUS_CODE_MIN
    )


def _is_retryable_exception(
    exception: BaseException,
    config: RetryConfig,
) -> bool:
    if isinstance(exception, httpx.HTTPStatusError):
        return is_retryable_status_code(exception.response.status_code)
    return isinstance(exception, config.retryable_exceptions)


def get_retry_after_seconds(exception: BaseException | None) -> float | None:
    """Read how long the server asked us to wait, if it did.

    Args:
        exception: The exception that the failed attempt raised.

    Returns:
        Seconds to wait from the response's `Retry-After` header (which is either a
        number of seconds or an HTTP date), or `None` if it is missing or invalid.
    """
    if not isinstance(exception, httpx.HTTPStatusError):
        return None
    value = exception.response.headers.get("Retry-After", "").strip()
    if value.isascii() and value.isdigit():
        return float(value)
    try:
        retry_at = parsedate_to_datetime(value)
    except (ValueError, OverflowError):
        # `OverflowError` comes from dates with absurd years.
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=UTC)
    return max(0.0, (retry_at - datetime.now(UTC)).total_seconds())


def _wait_for_retry(config: RetryConfig) -> Callable[[RetryCallState], float]:
    """Back off exponentially, and wait at least the server's `Retry-After`.

    Two caps can make a retry come earlier than the server asked:

    - A `Retry-After` is honoured only up to `max_retry_after_seconds`, so a server
      asking for 900 seconds gets a 600-second wait with the defaults.
    - The waits of one call add up to at most `max_total_wait_seconds`, so the last
      wait is shortened to fit, and the call gives up once that total is reached.
    """
    backoff = wait_random_exponential(
        multiplier=config.base_delay_seconds,
        exp_base=2,
        max=config.max_delay_seconds,
    )

    def wait(retry_state: RetryCallState) -> float:
        _, exception = get_retry_info(retry_state)
        retry_after = get_retry_after_seconds(exception) or 0.0
        seconds = max(
            backoff(retry_state), min(retry_after, config.max_retry_after_seconds)
        )
        if config.max_total_wait_seconds is not None:
            remaining = config.max_total_wait_seconds - retry_state.idle_for
            seconds = min(seconds, max(0.0, remaining))
        return seconds

    return wait


def _stop_retrying(config: RetryConfig) -> Callable[[RetryCallState], bool]:
    """Stop when attempts run out or the total wait has been used up."""
    out_of_attempts = stop_after_attempt(config.max_attempts)

    def stop(retry_state: RetryCallState) -> bool:
        if out_of_attempts(retry_state):
            return True
        return (
            config.max_total_wait_seconds is not None
            and retry_state.idle_for >= config.max_total_wait_seconds
        )

    return stop


def describe_wait_limit(config: RetryConfig) -> str:
    """Say when retries give up on waiting, for retry messages (empty if never)."""
    if config.max_total_wait_seconds is None:
        return ""
    return f"giving up after {config.max_total_wait_seconds / 60:g} minutes of waiting"


# Attribute on tenacity's `RetryCallState` that holds the last failed attempt's
# exception, for retry messages printed at the top of the next attempt.
_PREVIOUS_EXCEPTION_ATTR = "_deweypy_previous_exception"


def get_retry_info(retry_state: RetryCallState) -> tuple[int, BaseException | None]:
    """Extract attempt number and exception from retry state.

    Args:
        retry_state: The tenacity RetryCallState object.

    Returns:
        A tuple of (attempt_number, exception_or_none).
    """
    attempt = retry_state.attempt_number
    exception = None
    if retry_state.outcome is not None and retry_state.outcome.failed:
        exception = retry_state.outcome.exception()
    elif retry_state.outcome is None:
        # At the top of a retry, tenacity has already cleared the failed attempt's
        # outcome, so use the exception `_remember_failure` kept from it.
        exception = getattr(retry_state, _PREVIOUS_EXCEPTION_ATTR, None)
    return (attempt, exception)


def _remember_failure(retry_state: RetryCallState) -> None:
    """Keep the failed attempt's exception for the next attempt's retry message.

    Tenacity clears `outcome` before the next attempt starts, so without this a
    message printed at the top of that attempt can't say why the last one failed.
    """
    _, exception = get_retry_info(retry_state)
    setattr(retry_state, _PREVIOUS_EXCEPTION_ATTR, exception)


def sync_retrying(config: RetryConfig | None = None) -> Retrying:
    """Create a synchronous Retrying context manager.

    Use this in a for loop to retry a block of code with exponential backoff:

        for attempt in sync_retrying(config):
            with attempt:
                if attempt.retry_state.attempt_number > 1:
                    # Log retry attempt...
                # Your code that might fail...

    Args:
        config: Retry configuration. Uses DEFAULT_RETRY_CONFIG if not provided.

    Returns:
        A tenacity Retrying instance configured for sync use.
    """
    if config is None:
        config = DEFAULT_RETRY_CONFIG

    return Retrying(
        stop=_stop_retrying(config),
        wait=_wait_for_retry(config),
        retry=retry_if_exception(lambda exc: _is_retryable_exception(exc, config)),
        before_sleep=_remember_failure,
        reraise=True,
    )


def async_retrying(config: RetryConfig | None = None) -> AsyncRetrying:
    """Create an asynchronous Retrying context manager.

    Use this in an async for loop to retry a block of code with exponential backoff:

        async for attempt in async_retrying(config):
            with attempt:
                if attempt.retry_state.attempt_number > 1:
                    # Log retry attempt...
                # Your async code that might fail...

    Args:
        config: Retry configuration. Uses DEFAULT_RETRY_CONFIG if not provided.

    Returns:
        A tenacity AsyncRetrying instance configured for async use.
    """
    if config is None:
        config = DEFAULT_RETRY_CONFIG

    return AsyncRetrying(
        stop=_stop_retrying(config),
        wait=_wait_for_retry(config),
        retry=retry_if_exception(lambda exc: _is_retryable_exception(exc, config)),
        before_sleep=_remember_failure,
        reraise=True,
    )


def format_retry_message(
    *,
    attempt: int,
    max_attempts: int,
    file_name: str,
    exception: BaseException | None,
    page_num: int | None = None,
    record_num: int | None = None,
    waited_seconds: float | None = None,
) -> str:
    """Format a user-friendly retry message for display.

    Args:
        attempt: Current attempt number (1-indexed).
        max_attempts: Maximum number of attempts.
        file_name: Name of the file being downloaded.
        exception: The exception that caused the retry, if any.
        page_num: Optional page number for context.
        record_num: Optional record number for context.
        waited_seconds: How long this retry waited after the failure, if known.

    Returns:
        A formatted string suitable for rich console output.
    """
    # Build the location context if available.
    location = ""
    if page_num is not None and record_num is not None:
        location = f"(page_num={page_num}, record_num={record_num}) "

    # Get a short exception description, without any URL secret in it.
    error_desc = ""
    if exception is not None:
        description = describe_error(exception)
        # Truncate long exception messages.
        if len(description) > 120:
            description = description[:117] + "..."
        error_desc = f": {description}"

    waited = ""
    if waited_seconds is not None:
        waited = f" (after waiting {waited_seconds:.0f}s)"

    return (
        f"[yellow]{location}Retry {attempt}/{max_attempts} for "
        f"{file_name}{error_desc}{waited}[/yellow]"
    )
