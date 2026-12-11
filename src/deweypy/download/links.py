from __future__ import annotations

import asyncio
import os
import re
import stat
import threading
import time
import uuid
from collections.abc import Awaitable, Callable
from pathlib import PurePath
from typing import Final

import httpx

from deweypy.download.types import DownloadItemDict, GetFilesDict

# How many times one file may get a fresh link after its link is refused.
MAX_LINK_REFRESHES: int = 2

# A fresh link refused this soon after its page was fetched wasn't refused for being
# old: the key has probably been revoked or lost access to the data.
FRESH_LINK_REFUSED_WINDOW_SECONDS: float = 600.0

# Ask for the stored bytes as they are, with no compression added on the way, so the
# saved file matches the size in the file listing.
IDENTITY_ENCODING_HEADERS: dict[str, str] = {"Accept-Encoding": "identity"}

# A URL's query string and fragment, which carry a download link's secret or a
# storage URL's signature.
_URL_SECRET_PATTERN: Final = re.compile(
    r"(?P<base>\b[a-zA-Z][a-zA-Z0-9+.-]*://[^\s'\"<>?#]*)[?#][^\s'\"<>]*"
)


def redact_urls(text: str) -> str:
    """`text` with the query string and fragment of every URL in it replaced.

    Download links carry their secret in the query string, and the storage URLs
    they redirect to carry a signature there, so neither may be printed or put in
    an exception's message.
    """
    return _URL_SECRET_PATTERN.sub(r"\g<base>?<redacted>", text)


def describe_error(exception: BaseException) -> str:
    """A short description of `exception` that is safe to print.

    An HTTP error is described by its status alone, since httpx puts the full URL
    in its message; any URL in another exception's message is redacted.
    """
    if isinstance(exception, httpx.HTTPStatusError):
        response = exception.response
        return f"HTTP {response.status_code} {response.reason_phrase}".strip()
    name = type(exception).__name__
    text = redact_urls(str(exception))
    return f"{name}: {text}" if text else name


class DownloadError(Exception):
    """A file could not be downloaded as listed."""


class AmbiguousFileNameError(DownloadError):
    """Two listed files share a name, so a download could fetch or overwrite the
    wrong one."""


class UnexpectedDownloadResponseError(DownloadError):
    """The server answered, but not with the whole file."""


class FileChangedError(DownloadError):
    """The listing now has a different version of a file than when it was first
    listed, so a fresh link would download something else."""


class LinkRefreshError(DownloadError):
    """Fresh links for a page of the file listing couldn't be had."""


def safe_download_error(file_name: str, exception: BaseException) -> DownloadError:
    """A `DownloadError` for `file_name` that is safe to raise or print.

    Its message has no URL secret in it, and it has no cause or context, so a
    traceback can't show the original exception's message either. Raise it outside
    any `except` block, or Python sets the context again.
    """
    if isinstance(exception, DownloadError):
        error_type: type[DownloadError] = type(exception)
        message = redact_urls(str(exception))
    else:
        error_type = DownloadError
        message = describe_error(exception)
    return error_type(f"Error downloading {file_name}: {message}")


def partial_file_path[P: PurePath](path: P) -> P:
    """A temporary path for one transfer of `path`, in the same folder.

    Each call gives a new name, so two processes or threads downloading the same
    file never write to one temporary file. The transfer renames it to `path` only
    once it is complete and checked, so an error page or a partial download never
    sits under the final name. The name is short and doesn't contain the file's
    own name, so it fits wherever the file's name does. The leading dot keeps it
    out of most listings.
    """
    return path.with_name(f".deweypy-{uuid.uuid4().hex}.part")


def keep_existing_mode(
    part_path: str | os.PathLike[str], path: str | os.PathLike[str]
) -> None:
    """Give `part_path` the permission bits of the file at `path`, if there is one.

    Replacing a file shouldn't loosen or tighten who can read it, so a file saved
    as 0600 stays 0600. A new file keeps the mode it was created with, which
    follows the umask.
    """
    try:
        mode = os.stat(path).st_mode
    except FileNotFoundError:
        return
    os.chmod(part_path, stat.S_IMODE(mode))


def is_refused_link_error(exception: BaseException) -> bool:
    """Whether a download failed because its link was refused (HTTP 403).

    Download links and the storage URLs they redirect to expire, and an expired one
    answers 403. A fresh link from the file listing fixes that.
    """
    return (
        isinstance(exception, httpx.HTTPStatusError)
        and exception.response.status_code == 403
    )


def check_download_response(response: httpx.Response) -> None:
    """Raise unless `response` is the whole file (HTTP 200).

    Error statuses raise `httpx.HTTPStatusError`, which the retry rules understand.
    Any other non-200 success, such as a 206 partial response, is not the file.
    """
    response.raise_for_status()
    if response.status_code != 200:
        raise UnexpectedDownloadResponseError(
            f"Expected HTTP 200 with the whole file, got HTTP {response.status_code}."
        )


def check_downloaded_size(
    *, file_name: str, expected_size: int | None, received_size: int
) -> None:
    """Raise if the bytes received don't match the listed size (when it is known)."""
    if expected_size is not None and received_size != expected_size:
        raise UnexpectedDownloadResponseError(
            f"Received {received_size:,} bytes for {file_name}, but the file listing "
            f"says {expected_size:,}. Any existing copy was left as it was."
        )


def find_listed_file(page: GetFilesDict, file_name: str) -> DownloadItemDict | None:
    """Find the entry for `file_name` in one page of the file listing.

    Raises `AmbiguousFileNameError` if more than one listed file has that name.
    """
    items = [
        download_link_info
        for download_link_info in page["download_links"]
        if download_link_info["file_name"] == file_name
    ]
    if len(items) > 1:
        raise AmbiguousFileNameError(
            f"The file listing has {len(items)} files named {file_name}, so a fresh "
            "link can't tell which one to download."
        )
    return items[0] if items else None


class _FreshLinkPages:
    """The state shared by `FreshLinkCache` and `AsyncFreshLinkCache`.

    Callers hold the page's lock around every method.
    """

    _FETCH: Final = object()

    def __init__(self, *, clock: Callable[[], float]) -> None:
        self._clock = clock
        # `{page_num: (page, when it was fetched)}`
        self._pages: dict[int, tuple[GetFilesDict, float]] = {}
        self._failures: dict[int, str] = {}

    def cached(
        self,
        *,
        page_num: int,
        file_name: str,
        listed_modified_at: str | None,
        refused_link: str,
    ) -> str | None | object:
        """The fresh link from the cached page, or `_FETCH` to fetch the page."""
        if (failure := self._failures.get(page_num)) is not None:
            raise LinkRefreshError(failure)
        if (cached := self._pages.get(page_num)) is None:
            return self._FETCH
        page, fetched_at = cached
        item = find_listed_file(page, file_name)
        if item is None or item["link"] != refused_link:
            return self._checked_link(item, file_name, listed_modified_at)
        # The link that was refused already came from this fetch.
        if self._clock() - fetched_at < FRESH_LINK_REFUSED_WINDOW_SECONDS:
            failure = (
                f"Fresh links from page {page_num} of the file listing were refused "
                "(HTTP 403) right after it was fetched, so the API key may have "
                "been revoked or lost access to this data. The page's other files "
                "won't fetch it again."
            )
            self._failures[page_num] = failure
            raise LinkRefreshError(failure)
        return self._FETCH

    def fetched(
        self,
        *,
        page_num: int,
        page: GetFilesDict,
        file_name: str,
        listed_modified_at: str | None,
    ) -> str | None:
        self._pages[page_num] = (page, self._clock())
        return self._checked_link(
            find_listed_file(page, file_name), file_name, listed_modified_at
        )

    def fetch_failed(self, *, page_num: int, exception: BaseException) -> str:
        failure = (
            f"Couldn't fetch page {page_num} of the file listing for fresh links "
            f"({describe_error(exception)}). The page's other files won't fetch it "
            "again."
        )
        self._failures[page_num] = failure
        return failure

    @staticmethod
    def _checked_link(
        item: DownloadItemDict | None, file_name: str, listed_modified_at: str | None
    ) -> str | None:
        if item is None:
            return None
        if listed_modified_at is not None and (
            (modified_at := item.get("modified_at")) != listed_modified_at
        ):
            raise FileChangedError(
                f"{file_name} changed on the server after it was listed (modified "
                f"{listed_modified_at} then, {modified_at} now), so it wasn't saved. "
                "Run the download again to get the current version."
            )
        return item["link"]


class FreshLinkCache:
    """Refreshed pages of the file listing, one per page number, shared by threads.

    Links expire together, so on a long run every remaining file of a page would
    otherwise fetch that page again on its own and run into the rate limit. Only one
    fetch per page is in flight at a time; the others wait for it and reuse it.

    A page that can't be refreshed (the fetch fails, or its fresh links are refused
    straight away, as with a revoked key) is remembered, and the page's other files
    fail at once instead of each trying again.
    """

    def __init__(self, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._lock = threading.Lock()
        self._page_locks: dict[int, threading.Lock] = {}
        self._state = _FreshLinkPages(clock=clock)

    def fresh_link(
        self,
        *,
        page_num: int,
        file_name: str,
        listed_modified_at: str | None,
        refused_link: str,
        fetch_page: Callable[[int], GetFilesDict],
    ) -> str | None:
        """A link for `file_name` that isn't `refused_link`, or `None` if the
        listing no longer has the file.

        Raises `FileChangedError` if the file's `modified_at` is no longer
        `listed_modified_at`, and `LinkRefreshError` if the page can't be
        refreshed.
        """
        with self._lock:
            page_lock = self._page_locks.setdefault(page_num, threading.Lock())
        with page_lock:
            link = self._state.cached(
                page_num=page_num,
                file_name=file_name,
                listed_modified_at=listed_modified_at,
                refused_link=refused_link,
            )
            if link is not _FreshLinkPages._FETCH:
                return link  # type: ignore[return-value]
            failure: str | None = None
            try:
                page = fetch_page(page_num)
            except Exception as e:
                failure = self._state.fetch_failed(page_num=page_num, exception=e)
            if failure is not None:
                raise LinkRefreshError(failure)
            return self._state.fetched(
                page_num=page_num,
                page=page,
                file_name=file_name,
                listed_modified_at=listed_modified_at,
            )


class AsyncFreshLinkCache:
    """`FreshLinkCache` for tasks on one event loop."""

    def __init__(self, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._page_locks: dict[int, asyncio.Lock] = {}
        self._state = _FreshLinkPages(clock=clock)

    async def fresh_link(
        self,
        *,
        page_num: int,
        file_name: str,
        listed_modified_at: str | None,
        refused_link: str,
        fetch_page: Callable[[int], Awaitable[GetFilesDict]],
    ) -> str | None:
        """See `FreshLinkCache.fresh_link`."""
        page_lock = self._page_locks.setdefault(page_num, asyncio.Lock())
        async with page_lock:
            link = self._state.cached(
                page_num=page_num,
                file_name=file_name,
                listed_modified_at=listed_modified_at,
                refused_link=refused_link,
            )
            if link is not _FreshLinkPages._FETCH:
                return link  # type: ignore[return-value]
            failure: str | None = None
            try:
                page = await fetch_page(page_num)
            except Exception as e:
                failure = self._state.fetch_failed(page_num=page_num, exception=e)
            if failure is not None:
                raise LinkRefreshError(failure)
            return self._state.fetched(
                page_num=page_num,
                page=page,
                file_name=file_name,
                listed_modified_at=listed_modified_at,
            )
