from __future__ import annotations

import asyncio
import threading
import uuid
from collections.abc import Awaitable, Callable
from pathlib import PurePath

import httpx

from deweypy.download.types import GetFilesDict

# How many times one file may get a fresh link after its link is refused.
MAX_LINK_REFRESHES: int = 2

# Ask for the stored bytes as they are, with no compression added on the way, so the
# saved file matches the size in the file listing.
IDENTITY_ENCODING_HEADERS: dict[str, str] = {"Accept-Encoding": "identity"}


class DownloadError(Exception):
    """A file could not be downloaded as listed."""


class AmbiguousFileNameError(DownloadError):
    """Two listed files share a name, so a download could fetch or overwrite the
    wrong one."""


class UnexpectedDownloadResponseError(DownloadError):
    """The server answered, but not with the whole file."""


def partial_file_path[P: PurePath](path: P) -> P:
    """A temporary path for one transfer of `path`, in the same folder.

    Each call gives a new name, so two processes or threads downloading the same
    file never write to one temporary file. The transfer renames it to `path` only
    once it is complete and checked, so an error page or a partial download never
    sits under the final name. The leading dot keeps it out of most listings.
    """
    return path.with_name(f".{path.name}.{uuid.uuid4().hex}.part")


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


def find_link(page: GetFilesDict, file_name: str) -> str | None:
    """Find the link for `file_name` in one page of the file listing.

    Raises `AmbiguousFileNameError` if more than one listed file has that name.
    """
    links = [
        download_link_info["link"]
        for download_link_info in page["download_links"]
        if download_link_info["file_name"] == file_name
    ]
    if len(links) > 1:
        raise AmbiguousFileNameError(
            f"The file listing has {len(links)} files named {file_name}, so a fresh "
            "link can't tell which one to download."
        )
    return links[0] if links else None


class FreshLinkCache:
    """Refreshed pages of the file listing, one per page number, shared by threads.

    Links expire together, so on a long run every remaining file of a page would
    otherwise fetch that page again on its own and run into the rate limit. Only one
    fetch per page is in flight at a time; the others wait for it and reuse it.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._page_locks: dict[int, threading.Lock] = {}
        self._pages: dict[int, GetFilesDict] = {}

    def fresh_link(
        self,
        *,
        page_num: int,
        file_name: str,
        refused_link: str,
        fetch_page: Callable[[int], GetFilesDict],
    ) -> str | None:
        """A link for `file_name` that isn't `refused_link`, or `None` if the
        listing no longer has the file."""
        with self._lock:
            page_lock = self._page_locks.setdefault(page_num, threading.Lock())
        with page_lock:
            page = self._pages.get(page_num)
            if page is None or find_link(page, file_name) == refused_link:
                page = fetch_page(page_num)
                self._pages[page_num] = page
            return find_link(page, file_name)


class AsyncFreshLinkCache:
    """`FreshLinkCache` for tasks on one event loop."""

    def __init__(self) -> None:
        self._page_locks: dict[int, asyncio.Lock] = {}
        self._pages: dict[int, GetFilesDict] = {}

    async def fresh_link(
        self,
        *,
        page_num: int,
        file_name: str,
        refused_link: str,
        fetch_page: Callable[[int], Awaitable[GetFilesDict]],
    ) -> str | None:
        """A link for `file_name` that isn't `refused_link`, or `None` if the
        listing no longer has the file."""
        page_lock = self._page_locks.setdefault(page_num, asyncio.Lock())
        async with page_lock:
            page = self._pages.get(page_num)
            if page is None or find_link(page, file_name) == refused_link:
                page = await fetch_page(page_num)
                self._pages[page_num] = page
            return find_link(page, file_name)
