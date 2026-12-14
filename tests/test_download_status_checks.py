from __future__ import annotations

import asyncio
import errno
import gzip
import logging
import os
import stat
import subprocess
import sys
import threading
import traceback
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Lock
from typing import Any, TypeAlias, cast

import httpx
import pytest
import respx
import typer
from aiopath import AsyncPath
from rich.progress import Progress

from deweypy.context import main_context
from deweypy.download.asynchronous import (
    AsyncDatasetDownloader,
    DownloadSingleFileInfo,
)
from deweypy.download.links import (
    FRESH_LINK_REFUSED_WINDOW_SECONDS,
    AmbiguousFileNameError,
    DownloadError,
    FileChangedError,
    FreshLinkCache,
    LinkRefreshError,
    partial_file_opener,
    partial_file_path,
    redact_urls,
)
from deweypy.download.retries import RetryConfig, format_retry_message
from deweypy.download.speed_testing import run_download_speed_test
from deweypy.download.synchronous import DatasetDownloader, DownloadSummary
from deweypy.main import download as download_command

FILES_URL = "https://api.deweydata.io/api/v1/external/data/some-dataset/files"
FULL_METADATA_URL = FILES_URL.removesuffix("/files") + "/metadata"
LINK = "https://downloads.deweydata.io/v1/files/some-file?secret=first"
FRESH_LINK = "https://downloads.deweydata.io/v1/files/some-file?secret=fresh"
FILE_NAME = "file-1.parquet"
CONTENT = b"PAR1" + b"x" * 1_000 + b"PAR1"

# No waiting between retries, and 3 attempts per download.
FAST_RETRIES = RetryConfig(max_attempts=3, base_delay_seconds=0, max_delay_seconds=0)

Download: TypeAlias = Callable[..., bool]


@pytest.fixture(autouse=True)
def api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(main_context, "_api_key", "test-api-key-0123456789abcdef")


# (link, file name, listed size) for one file to download.
Item: TypeAlias = tuple[str, str, int | None]


def download_many_sync(
    tmp_path: Path,
    items: list[Item],
    *,
    skip_existing: bool = True,
    replace_mismatched: bool = False,
    modified_at: str | None = None,
    errors: list[BaseException] | None = None,
    downloader: DatasetDownloader | None = None,
) -> list[bool]:
    """Download `items` at the same time, on threads of one downloader.

    Every item is listed with `modified_at`. The sync client prints failures rather
    than raising them, so `errors` stays empty.
    """
    if downloader is None:
        downloader = DatasetDownloader(
            "some-dataset",
            skip_existing=skip_existing,
            replace_mismatched=replace_mismatched,
        )
    downloader.retry_config = FAST_RETRIES
    progress = Progress()
    overall_task = progress.add_task("Overall", total=None, filename="All")
    progress_lock = Lock()

    def download_one(index: int, item: Item) -> bool:
        link, file_name, size = item
        *_, success = downloader._download_single_file(
            (link, file_name, size, tmp_path / file_name, 1, index + 1, modified_at),
            progress,
            overall_task,
            progress_lock,
        )
        return success

    with ThreadPoolExecutor(max_workers=len(items)) as executor:
        return list(executor.map(download_one, range(len(items)), items))


class RecordingQueue:
    def __init__(self) -> None:
        self.items: list[Any] = []

    async def put(self, item: Any) -> None:
        self.items.append(item)


def download_many_async(
    tmp_path: Path,
    items: list[Item],
    *,
    skip_existing: bool = True,
    replace_mismatched: bool = False,
    modified_at: str | None = None,
    errors: list[BaseException] | None = None,
    downloader: AsyncDatasetDownloader | None = None,
    logs: list[Any] | None = None,
) -> list[bool]:
    """Download `items` at the same time, as tasks of one downloader.

    Every item is listed with `modified_at`; the exception each failed download
    raised goes in `errors`, and every message sent to the log queue in `logs`.
    The async client always replaces a mismatched file (it downloads each dataset
    into its own folder), so `replace_mismatched` changes nothing here.
    """
    if downloader is None:
        downloader = AsyncDatasetDownloader("some-dataset", skip_existing=skip_existing)
    downloader.retry_config = FAST_RETRIES

    log_queue = RecordingQueue()

    async def run() -> list[bool]:
        async with (
            httpx.AsyncClient() as client_for_dewey,
            httpx.AsyncClient() as client_for_file_platform,
        ):

            async def download_one(index: int, item: Item) -> bool:
                link, file_name, size = item
                try:
                    await downloader._download_single_file(
                        client_for_dewey=client_for_dewey,
                        client_for_file_platform=client_for_file_platform,
                        info=DownloadSingleFileInfo(
                            link=link,
                            original_file_name=file_name,
                            file_size_bytes=size,
                            new_file_path=AsyncPath(tmp_path / file_name),
                            page_num=1,
                            record_num=index + 1,
                            modified_at=modified_at,
                        ),
                        log_queue=cast(Any, log_queue),
                        overall_queue_key="overall",
                        page_fetch_counter={1: []},
                    )
                except Exception as e:
                    if errors is not None:
                        errors.append(e)
                    return False
                return True

            return list(
                await asyncio.gather(
                    *(download_one(index, item) for index, item in enumerate(items))
                )
            )

    results = asyncio.run(run())
    if logs is not None:
        logs.extend(log_queue.items)
    return results


def download_sync(
    tmp_path: Path,
    *,
    link: str = LINK,
    size: int | None = len(CONTENT),
    skip_existing: bool = True,
    replace_mismatched: bool = False,
) -> bool:
    [success] = download_many_sync(
        tmp_path,
        [(link, FILE_NAME, size)],
        skip_existing=skip_existing,
        replace_mismatched=replace_mismatched,
    )
    return success


def download_async(
    tmp_path: Path,
    *,
    link: str = LINK,
    size: int | None = len(CONTENT),
    skip_existing: bool = True,
    replace_mismatched: bool = False,
) -> bool:
    [success] = download_many_async(
        tmp_path,
        [(link, FILE_NAME, size)],
        skip_existing=skip_existing,
        replace_mismatched=replace_mismatched,
    )
    return success


DownloadMany: TypeAlias = Callable[..., list[bool]]


@pytest.fixture(params=["sync", "async"])
def download_many(request: pytest.FixtureRequest) -> DownloadMany:
    return download_many_sync if request.param == "sync" else download_many_async


@pytest.fixture(params=["sync", "async"])
def download(request: pytest.FixtureRequest) -> Download:
    return download_sync if request.param == "sync" else download_async


def files_page(*links: str | None, file_name: str = FILE_NAME) -> httpx.Response:
    return files_page_of(
        [
            {"link": link, "file_name": file_name, "file_size_bytes": len(CONTENT)}
            for link in links
            if link is not None
        ]
    )


def files_page_of(download_links: list[dict[str, Any]]) -> httpx.Response:
    return httpx.Response(
        200, json={"download_links": download_links, "total_pages": 1}
    )


class DroppedConnectionStream(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A body that stops partway with a dropped connection."""

    def __iter__(self) -> Iterator[bytes]:
        yield CONTENT[:100]
        raise httpx.ReadError("connection dropped")

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield CONTENT[:100]
        raise httpx.ReadError("connection dropped")


def dropped_connection() -> httpx.Response:
    return httpx.Response(
        200,
        headers={"Content-Length": str(len(CONTENT))},
        stream=DroppedConnectionStream(),
    )


def assert_saved(tmp_path: Path) -> None:
    assert (tmp_path / FILE_NAME).read_bytes() == CONTENT
    assert [p.name for p in tmp_path.iterdir()] == [FILE_NAME]


def assert_nothing_saved(tmp_path: Path) -> None:
    assert list(tmp_path.iterdir()) == []


@respx.mock
def test_saves_a_good_response(download: Download, tmp_path: Path) -> None:
    respx.get(LINK).respond(200, content=CONTENT)

    assert download(tmp_path) is True
    assert_saved(tmp_path)


@respx.mock
def test_refused_link_gets_a_fresh_one(download: Download, tmp_path: Path) -> None:
    first = respx.get(LINK).respond(403, text="Download link has expired")
    listing = respx.get(FILES_URL).mock(return_value=files_page(FRESH_LINK))
    fresh = respx.get(FRESH_LINK).respond(200, content=CONTENT)

    assert download(tmp_path) is True
    assert_saved(tmp_path)
    assert first.call_count == 1
    assert [c.request.url.params["page"] for c in listing.calls] == ["1"]
    assert fresh.call_count == 1


@respx.mock
def test_refused_link_fails_when_the_listing_no_longer_has_the_file(
    download: Download, tmp_path: Path
) -> None:
    respx.get(LINK).respond(403, text="Download link has expired")
    respx.get(FILES_URL).mock(return_value=files_page(None))

    assert download(tmp_path) is False
    assert_nothing_saved(tmp_path)


@respx.mock
def test_refused_link_gives_up_after_a_few_fresh_links(
    download: Download, tmp_path: Path
) -> None:
    # A fresh link refused right after it was fetched isn't old, so the listing
    # isn't fetched a second time.
    respx.get(LINK).respond(403)
    listing = respx.get(FILES_URL).mock(return_value=files_page(FRESH_LINK))
    fresh = respx.get(FRESH_LINK).respond(403)

    assert download(tmp_path) is False
    assert_nothing_saved(tmp_path)
    assert listing.call_count == 1
    assert fresh.call_count == 1


@respx.mock
def test_missing_file_fails_without_retrying(
    download: Download, tmp_path: Path
) -> None:
    route = respx.get(LINK).respond(404, text="Download link not found")
    listing = respx.get(FILES_URL)

    assert download(tmp_path) is False
    assert_nothing_saved(tmp_path)
    assert route.call_count == 1
    assert listing.call_count == 0


@respx.mock
@pytest.mark.parametrize("status_code", [429, 500, 503])
def test_server_errors_are_retried(
    download: Download, tmp_path: Path, status_code: int
) -> None:
    route = respx.get(LINK).mock(
        side_effect=[
            httpx.Response(status_code, text="<html>error</html>"),
            httpx.Response(200, content=CONTENT),
        ]
    )

    assert download(tmp_path) is True
    assert_saved(tmp_path)
    assert route.call_count == 2


@respx.mock
def test_server_error_that_persists_saves_nothing(
    download: Download, tmp_path: Path
) -> None:
    route = respx.get(LINK).respond(500, text="<html>error</html>")

    assert download(tmp_path) is False
    assert_nothing_saved(tmp_path)
    assert route.call_count == FAST_RETRIES.max_attempts


@respx.mock
def test_dropped_connection_is_retried(download: Download, tmp_path: Path) -> None:
    route = respx.get(LINK).mock(
        side_effect=[dropped_connection(), httpx.Response(200, content=CONTENT)]
    )

    assert download(tmp_path) is True
    assert_saved(tmp_path)
    assert route.call_count == 2


@respx.mock
def test_dropped_connection_that_persists_leaves_no_partial_file(
    download: Download, tmp_path: Path
) -> None:
    respx.get(LINK).mock(side_effect=lambda request: dropped_connection())

    assert download(tmp_path) is False
    assert_nothing_saved(tmp_path)


@respx.mock
def test_failed_download_keeps_an_existing_file_untouched(
    download: Download, tmp_path: Path
) -> None:
    # An older file of another size is downloaded again; if that fails, the old
    # file stays as it was rather than being replaced by an error page.
    (tmp_path / FILE_NAME).write_bytes(b"older")
    respx.get(LINK).respond(404)

    assert download(tmp_path) is False
    assert (tmp_path / FILE_NAME).read_bytes() == b"older"
    assert [p.name for p in tmp_path.iterdir()] == [FILE_NAME]


@respx.mock
def test_sync_redownloads_a_saved_error_page_when_asked(tmp_path: Path) -> None:
    # Older versions saved error pages under the final name. By default a file of
    # the wrong size is kept (it may be another dataset's); `replace_mismatched`
    # downloads it again.
    error_page = "<Error><Code>AccessDenied</Code></Error>"
    (tmp_path / FILE_NAME).write_text(error_page)
    route = respx.get(LINK).respond(200, content=CONTENT)

    assert download_sync(tmp_path) is False
    assert (tmp_path / FILE_NAME).read_text() == error_page
    assert route.call_count == 0

    assert download_sync(tmp_path, replace_mismatched=True) is True
    assert_saved(tmp_path)


@respx.mock
def test_async_refused_storage_url_gets_a_fresh_link(tmp_path: Path) -> None:
    # A Dewey link redirects to a storage URL, and the storage URL has expired.
    dewey_link = "https://api.deweydata.io/api/v1/download/some-file?secret=first"
    fresh_dewey_link = "https://api.deweydata.io/api/v1/download/some-file?secret=new"
    respx.get(dewey_link).respond(302, headers={"Location": "https://s3.test/old"})
    respx.get("https://s3.test/old").respond(403, text="<Error>Expired</Error>")
    respx.get(FILES_URL).mock(return_value=files_page(fresh_dewey_link))
    respx.get(fresh_dewey_link).respond(
        302, headers={"Location": "https://s3.test/new"}
    )
    respx.get("https://s3.test/new").respond(200, content=CONTENT)

    assert download_async(tmp_path, link=dewey_link) is True
    assert_saved(tmp_path)


# --- One temporary file per transfer -------------------------------------------


class TwoPartStream(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A body sent in two halves. Between them, it waits until every transfer that
    shares its barrier has received its first half."""

    def __init__(
        self,
        content: bytes,
        *,
        barrier: threading.Barrier | None = None,
        async_barrier: asyncio.Barrier | None = None,
    ) -> None:
        self.halves = (content[: len(content) // 2], content[len(content) // 2 :])
        self.barrier = barrier
        self.async_barrier = async_barrier

    def __iter__(self) -> Iterator[bytes]:
        yield self.halves[0]
        if self.barrier is not None:
            self.barrier.wait(timeout=10)
        yield self.halves[1]

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield self.halves[0]
        if self.async_barrier is not None:
            await asyncio.wait_for(self.async_barrier.wait(), timeout=10)
        yield self.halves[1]


def test_each_transfer_gets_its_own_temporary_file(tmp_path: Path) -> None:
    final = tmp_path / FILE_NAME
    first, second = partial_file_path(final), partial_file_path(final)
    assert first != second
    assert first.parent == second.parent == tmp_path
    assert first.name.startswith(".deweypy-") and first.name.endswith(".part")
    # Short, and without the file's own name, so it fits wherever that name fits.
    assert FILE_NAME not in first.name and len(first.name) == 46


@respx.mock
@pytest.mark.parametrize("client", ["sync", "async"])
def test_two_transfers_of_one_file_never_mix_bytes(tmp_path: Path, client: str) -> None:
    # Both transfers write their first half before either writes its second. With
    # a shared temporary file, the published file would mix the two bodies.
    first_body = b"A" * len(CONTENT)
    second_body = b"B" * len(CONTENT)
    barrier = threading.Barrier(2) if client == "sync" else None
    async_barrier = asyncio.Barrier(2) if client == "async" else None

    def respond(body: bytes) -> Callable[[httpx.Request], httpx.Response]:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                headers={"Content-Length": str(len(body))},
                stream=TwoPartStream(
                    body,
                    barrier=barrier,
                    async_barrier=async_barrier,
                ),
            )

        return handler

    respx.get(LINK).mock(side_effect=respond(first_body))
    respx.get(FRESH_LINK).mock(side_effect=respond(second_body))
    items: list[Item] = [
        (LINK, FILE_NAME, len(CONTENT)),
        (FRESH_LINK, FILE_NAME, len(CONTENT)),
    ]

    download_many = download_many_sync if client == "sync" else download_many_async
    results = download_many(tmp_path, items)

    assert results == [True, True]
    assert (tmp_path / FILE_NAME).read_bytes() in (first_body, second_body)
    assert [p.name for p in tmp_path.iterdir()] == [FILE_NAME]


@respx.mock
def test_leftover_temporary_files_of_other_transfers_are_left_alone(
    download: Download, tmp_path: Path
) -> None:
    leftover = tmp_path / ".deweypy-0123456789abcdef0123456789abcdef.part"
    leftover.write_bytes(b"another process")
    respx.get(LINK).respond(200, content=CONTENT)

    assert download(tmp_path) is True
    assert (tmp_path / FILE_NAME).read_bytes() == CONTENT
    assert leftover.read_bytes() == b"another process"


# --- Ambiguous names --------------------------------------------------------------


@respx.mock
def test_refused_link_is_not_refreshed_from_an_ambiguous_listing(
    download: Download, tmp_path: Path
) -> None:
    respx.get(LINK).respond(403)
    respx.get(FILES_URL).mock(return_value=files_page(FRESH_LINK, f"{FRESH_LINK}2"))
    fresh = respx.get(FRESH_LINK)

    assert download(tmp_path) is False
    assert_nothing_saved(tmp_path)
    assert fresh.call_count == 0


def sync_full_download(tmp_path: Path) -> DownloadSummary:
    downloader = DatasetDownloader("some-dataset")
    downloader.retry_config = FAST_RETRIES
    # `download()` returns nothing, as it always did (`sys.exit(download())`
    # exits 0); the summary is an attribute.
    result: object = downloader.download()  # type: ignore[func-returns-value]
    assert result is None
    assert downloader.last_summary is not None
    return downloader.last_summary


def async_full_download(tmp_path: Path) -> None:
    downloader = AsyncDatasetDownloader("some-dataset", folder_name="out")
    downloader.retry_config = FAST_RETRIES
    asyncio.run(downloader.download_all())


@pytest.fixture
def full_download_setup(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point downloads at `tmp_path` and mock the metadata endpoint. The async
    client's aiohttp transport is swapped for httpx's, so `respx` sees requests."""
    monkeypatch.setattr(main_context, "_download_directory", tmp_path)

    def make_async_client(**kwargs: Any) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            headers=kwargs.get("headers") or {"X-API-Key": "test-api-key"}
        )

    monkeypatch.setattr(
        "deweypy.download.asynchronous.make_async_client", make_async_client
    )
    respx.get(FILES_URL.removesuffix("/files") + "/metadata").respond(
        json={
            "partition_column": None,
            "partition_aggregation": None,
            "total_files": 2,
            "total_size": 2 * len(CONTENT),
        }
    )
    return tmp_path


@respx.mock
def test_sync_downloads_only_the_first_of_two_files_for_one_path(
    full_download_setup: Path,
) -> None:
    respx.get(FILES_URL).mock(return_value=files_page(LINK, FRESH_LINK))
    first = respx.get(LINK).respond(200, content=CONTENT)
    second = respx.get(FRESH_LINK).respond(200, content=b"other")

    summary = sync_full_download(full_download_setup)

    assert summary == DownloadSummary(
        files_listed=2, successful_downloads=1, failed_file_names=(FILE_NAME,)
    )
    assert (full_download_setup / "dataset-slug" / FILE_NAME).read_bytes() == CONTENT
    assert (first.call_count, second.call_count) == (1, 0)


@respx.mock
def test_async_refuses_a_second_file_for_one_path(full_download_setup: Path) -> None:
    respx.get(FILES_URL).mock(return_value=files_page(LINK, FRESH_LINK))
    respx.get(LINK).respond(200, content=CONTENT)
    second = respx.get(FRESH_LINK).respond(200, content=b"other")

    with pytest.raises(ExceptionGroup) as excinfo:
        async_full_download(full_download_setup)

    assert excinfo.group_contains(AmbiguousFileNameError)
    assert second.call_count == 0
    # The first file may or may not finish before the error stops the run.
    saved = full_download_setup / "out" / FILE_NAME
    assert not saved.exists() or saved.read_bytes() == CONTENT


# --- Refreshed pages are shared -----------------------------------------------------


@respx.mock
def test_files_with_expired_links_share_one_refreshed_page(
    download_many: DownloadMany, tmp_path: Path
) -> None:
    names = [f"file-{index}.parquet" for index in range(6)]
    for name in names:
        respx.get(f"{LINK}&name={name}").respond(403)
        respx.get(f"{FRESH_LINK}&name={name}").respond(200, content=CONTENT)
    listing = respx.get(FILES_URL).mock(
        return_value=files_page_of(
            [
                {
                    "link": f"{FRESH_LINK}&name={name}",
                    "file_name": name,
                    "file_size_bytes": len(CONTENT),
                }
                for name in names
            ]
        )
    )

    results = download_many(
        tmp_path, [(f"{LINK}&name={name}", name, len(CONTENT)) for name in names]
    )

    assert results == [True] * len(names)
    assert listing.call_count == 1
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(names)


# --- The size is checked before the rename ----------------------------------------


@respx.mock
def test_partial_content_response_never_replaces_a_file(
    download: Download, tmp_path: Path
) -> None:
    (tmp_path / FILE_NAME).write_bytes(b"older")
    route = respx.get(LINK).respond(206, content=CONTENT[:100])

    assert download(tmp_path, skip_existing=False) is False
    assert (tmp_path / FILE_NAME).read_bytes() == b"older"
    assert [p.name for p in tmp_path.iterdir()] == [FILE_NAME]
    assert route.call_count == 1


@respx.mock
def test_short_body_never_replaces_a_file(download: Download, tmp_path: Path) -> None:
    (tmp_path / FILE_NAME).write_bytes(b"older")
    respx.get(LINK).respond(200, content=CONTENT[:100])

    assert download(tmp_path, skip_existing=False) is False
    assert (tmp_path / FILE_NAME).read_bytes() == b"older"
    assert [p.name for p in tmp_path.iterdir()] == [FILE_NAME]


# --- Compressed responses ---------------------------------------------------------


@respx.mock
def test_compressed_response_is_saved_as_stored(
    download: Download, tmp_path: Path
) -> None:
    # A file stored with `Content-Encoding: gzip` is listed at its stored size, so
    # the stored bytes are what gets saved; then the next run skips it.
    stored = gzip.compress(CONTENT)
    route = respx.get(LINK).respond(
        200, content=stored, headers={"Content-Encoding": "gzip"}
    )

    assert download(tmp_path, size=len(stored)) is True
    assert (tmp_path / FILE_NAME).read_bytes() == stored
    assert route.calls.last.request.headers["Accept-Encoding"] == "identity"

    assert download(tmp_path, size=len(stored)) is True
    assert route.call_count == 1


# --- No listed size ---------------------------------------------------------------


@respx.mock
def test_file_without_a_listed_size_is_downloaded(
    download: Download, tmp_path: Path
) -> None:
    route = respx.get(LINK).respond(200, content=CONTENT)

    assert download(tmp_path, size=None) is True
    assert_saved(tmp_path)

    # With nothing to compare, an existing file isn't known to be complete, so it
    # is fetched again (by the sync client only when asked to replace it).
    assert download(tmp_path, size=None, replace_mismatched=True) is True
    assert route.call_count == 2


@respx.mock
@pytest.mark.parametrize("client", ["sync", "async"])
def test_listing_without_sizes_downloads(
    full_download_setup: Path, client: str
) -> None:
    respx.get(FILES_URL).mock(
        return_value=files_page_of([{"link": LINK, "file_name": FILE_NAME}])
    )
    respx.get(LINK).respond(200, content=CONTENT)

    if client == "sync":
        summary = sync_full_download(full_download_setup)
        assert summary.failed_downloads == 0
        saved = full_download_setup / "dataset-slug" / FILE_NAME
    else:
        async_full_download(full_download_setup)
        saved = full_download_setup / "out" / FILE_NAME
    assert saved.read_bytes() == CONTENT


# --- Exit status ------------------------------------------------------------------


@respx.mock
def test_sync_run_reports_failed_files(
    full_download_setup: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    respx.get(FILES_URL).mock(
        return_value=files_page_of(
            [
                {"link": LINK, "file_name": "a.parquet", "file_size_bytes": 1},
                {"link": FRESH_LINK, "file_name": "b.parquet", "file_size_bytes": 1},
            ]
        )
    )
    respx.get(LINK).respond(404)
    respx.get(FRESH_LINK).respond(404)

    summary = sync_full_download(full_download_setup)

    assert summary.successful_downloads == 0
    assert sorted(summary.failed_file_names) == ["a.parquet", "b.parquet"]
    output = " ".join(capsys.readouterr().out.split())
    assert "2 of 2 files failed to download" in output
    assert "Data is downloaded!" not in output


@respx.mock
def test_download_command_exits_with_an_error_when_files_fail(
    full_download_setup: Path,
) -> None:
    respx.get(FILES_URL).mock(return_value=files_page(LINK))
    respx.get(LINK).respond(404)

    with pytest.raises(typer.Exit) as excinfo:
        download_command(
            "some-dataset",
            partition_key_after=None,
            partition_key_before=None,
            skip_existing=True,
            max_retries=1,
        )
    assert excinfo.value.exit_code == 1


@respx.mock
def test_download_command_succeeds_when_every_file_downloads(
    full_download_setup: Path,
) -> None:
    respx.get(FILES_URL).mock(return_value=files_page(LINK))
    respx.get(LINK).respond(200, content=CONTENT)

    download_command(
        "some-dataset",
        partition_key_after=None,
        partition_key_before=None,
        skip_existing=True,
        max_retries=1,
    )


# --- No URL secret in any output ---------------------------------------------------

SECRETS = ("secret=first", "secret=fresh")


def assert_no_secret(*texts: str) -> None:
    for text in texts:
        for secret in SECRETS:
            assert secret not in text


def exception_texts(exception: BaseException) -> list[str]:
    """Everything a traceback or a log of `exception` could show."""
    texts = ["".join(traceback.format_exception(exception)), repr(exception)]
    seen: set[int] = set()
    current: BaseException | None = exception
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        texts.append(str(current))
        if isinstance(current, BaseExceptionGroup):
            for inner in current.exceptions:
                texts.extend(exception_texts(inner))
        current = current.__cause__ or current.__context__
    return texts


def test_redact_urls_replaces_each_url_whole() -> None:
    # Links carry a secret in the query string, a signature, or an ID in the path
    # (`/api/v1/downloads/<id>/link`), so no part of a URL is kept.
    text = (
        f"Server error '503 Service Unavailable' for url '{LINK}'\n"
        "and https://bucket.example.com/key.parquet?X-Amz-Signature=abc#frag "
        "and https://api.example.com/api/v1/downloads/"
        "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0/link "
        "and https://example.com"
    )

    redacted = redact_urls(text)

    assert redacted == (
        "Server error '503 Service Unavailable' for url '<redacted-url>\n"
        "and <redacted-url> and <redacted-url> and <redacted-url>"
    )


def test_retry_message_has_no_url_secret() -> None:
    error = httpx.ConnectError(f"Can't connect to {LINK}")

    message = format_retry_message(
        attempt=2, max_attempts=3, file_name=FILE_NAME, exception=error
    )

    assert_no_secret(message)
    assert "ConnectError" in message


def test_file_info_repr_has_no_link() -> None:
    info = DownloadSingleFileInfo(
        link=LINK,
        original_file_name=FILE_NAME,
        file_size_bytes=1,
        new_file_path=AsyncPath(FILE_NAME),
        page_num=1,
        record_num=1,
    )

    assert_no_secret(repr(info))


@respx.mock
@pytest.mark.parametrize("status_code", [403, 503])
def test_failed_sync_download_prints_no_url_secret(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], status_code: int
) -> None:
    # 503 runs out of retries; 403 gets a fresh link, which is refused too.
    respx.get(LINK).respond(status_code)
    respx.get(FILES_URL).mock(return_value=files_page(FRESH_LINK))
    respx.get(FRESH_LINK).respond(status_code)

    assert download_sync(tmp_path) is False

    output = capsys.readouterr().out
    assert f"HTTP {status_code}" in output
    assert_no_secret(output)


@respx.mock
@pytest.mark.parametrize("status_code", [403, 503])
def test_failed_async_download_raises_and_logs_no_url_secret(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], status_code: int
) -> None:
    respx.get(LINK).respond(status_code)
    respx.get(FILES_URL).mock(return_value=files_page(FRESH_LINK))
    respx.get(FRESH_LINK).respond(status_code)
    errors: list[BaseException] = []
    logs: list[Any] = []

    assert download_many_async(
        tmp_path, [(LINK, FILE_NAME, len(CONTENT))], errors=errors, logs=logs
    ) == [False]

    [error] = errors
    assert isinstance(error, DownloadError)
    assert error.__cause__ is None and error.__context__ is None
    assert_no_secret(*exception_texts(error), *map(repr, logs))
    assert_no_secret(capsys.readouterr().out)


@respx.mock
def test_failed_async_run_shows_no_url_secret(
    full_download_setup: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    respx.get(FILES_URL).mock(return_value=files_page(LINK))
    respx.get(LINK).respond(503)

    with pytest.raises(BaseException) as excinfo:
        async_full_download(full_download_setup)

    assert_no_secret(*exception_texts(excinfo.value), capsys.readouterr().out)


@respx.mock
def test_failed_sync_run_prints_no_url_secret(
    full_download_setup: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    respx.get(FILES_URL).mock(return_value=files_page(LINK))
    respx.get(LINK).respond(503)

    summary = sync_full_download(full_download_setup)

    assert summary.failed_downloads == 1
    assert_no_secret(capsys.readouterr().out)


# --- A refresh never accepts another version of the file --------------------------

LISTED_AT = "2026-01-01T00:00:00+00:00"


def files_page_modified_at(modified_at: str | None) -> httpx.Response:
    return files_page_of(
        [
            {
                "link": FRESH_LINK,
                "file_name": FILE_NAME,
                "file_size_bytes": len(CONTENT),
                "modified_at": modified_at,
            }
        ]
    )


@respx.mock
@pytest.mark.parametrize("client", ["sync", "async"])
def test_refresh_refuses_a_file_that_changed_since_it_was_listed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], client: str
) -> None:
    # Same name and size, so only `modified_at` tells the two versions apart.
    respx.get(LINK).respond(403)
    respx.get(FILES_URL).mock(
        return_value=files_page_modified_at("2026-02-01T00:00:00+00:00")
    )
    fresh = respx.get(FRESH_LINK).respond(200, content=CONTENT)
    errors: list[BaseException] = []

    download_many = download_many_sync if client == "sync" else download_many_async
    results = download_many(
        tmp_path,
        [(LINK, FILE_NAME, len(CONTENT))],
        modified_at=LISTED_AT,
        errors=errors,
    )

    assert results == [False]
    assert_nothing_saved(tmp_path)
    assert fresh.call_count == 0
    message = capsys.readouterr().out if client == "sync" else str(errors[0])
    assert "changed on the server after it was listed" in " ".join(message.split())
    if client == "async":
        assert isinstance(errors[0], FileChangedError)


@respx.mock
@pytest.mark.parametrize("client", ["sync", "async"])
def test_refresh_accepts_the_same_version_of_the_file(
    tmp_path: Path, client: str
) -> None:
    respx.get(LINK).respond(403)
    respx.get(FILES_URL).mock(return_value=files_page_modified_at(LISTED_AT))
    respx.get(FRESH_LINK).respond(200, content=CONTENT)

    download_many = download_many_sync if client == "sync" else download_many_async
    results = download_many(
        tmp_path, [(LINK, FILE_NAME, len(CONTENT))], modified_at=LISTED_AT
    )

    assert results == [True]
    assert_saved(tmp_path)


def test_sync_run_passes_on_each_files_listed_modified_at(
    monkeypatch: pytest.MonkeyPatch, full_download_setup: Path
) -> None:
    seen: list[Any] = []

    def record(self: Any, download_info: Any, *args: Any) -> tuple[Any, ...]:
        seen.append(download_info[-1])
        return (download_info[1], download_info[1], download_info[3], True)

    monkeypatch.setattr(DatasetDownloader, "_download_single_file", record)
    with respx.mock:
        respx.get(FULL_METADATA_URL).respond(
            json={
                "partition_column": None,
                "partition_aggregation": None,
                "total_files": 1,
                "total_size": len(CONTENT),
            }
        )
        respx.get(FILES_URL).mock(return_value=files_page_modified_at(LISTED_AT))
        sync_full_download(full_download_setup)

    assert seen == [LISTED_AT]


# --- Permissions of a replaced file ------------------------------------------------


@pytest.fixture
def umask_022() -> Iterator[None]:
    previous = os.umask(0o022)
    try:
        yield
    finally:
        os.umask(previous)


@respx.mock
def test_replacing_a_file_keeps_its_permissions(
    download: Download, tmp_path: Path, umask_022: None
) -> None:
    existing = tmp_path / FILE_NAME
    existing.write_bytes(b"older")
    existing.chmod(0o600)
    respx.get(LINK).respond(200, content=CONTENT)

    assert download(tmp_path, replace_mismatched=True) is True
    assert existing.read_bytes() == CONTENT
    assert stat.S_IMODE(existing.stat().st_mode) == 0o600


@respx.mock
def test_a_new_file_follows_the_umask(
    download: Download, tmp_path: Path, umask_022: None
) -> None:
    respx.get(LINK).respond(200, content=CONTENT)

    assert download(tmp_path) is True
    assert stat.S_IMODE((tmp_path / FILE_NAME).stat().st_mode) == 0o644


# --- Long file names ----------------------------------------------------------------


@respx.mock
def test_a_long_file_name_downloads(
    download_many: DownloadMany, tmp_path: Path
) -> None:
    # 220 bytes is a valid name; the temporary name must fit too.
    long_name = "x" * 212 + ".parquet"
    assert len(long_name.encode()) == 220, "Pre-condition"
    respx.get(LINK).respond(200, content=CONTENT)

    assert download_many(tmp_path, [(LINK, long_name, len(CONTENT))]) == [True]
    assert (tmp_path / long_name).read_bytes() == CONTENT


# --- A page that can't be refreshed fails its other files at once ------------------


def six_files() -> list[Item]:
    return [
        (f"{LINK}&name=file-{index}.parquet", f"file-{index}.parquet", len(CONTENT))
        for index in range(6)
    ]


@respx.mock
def test_a_refused_listing_is_fetched_once_for_a_page(
    download_many: DownloadMany, tmp_path: Path
) -> None:
    # A revoked key: every link and the listing itself are refused.
    for link, _name, _size in six_files():
        respx.get(link).respond(403)
    listing = respx.get(FILES_URL).respond(401)

    results = download_many(tmp_path, six_files())

    assert results == [False] * 6
    assert listing.call_count == 1
    assert_nothing_saved(tmp_path)


@respx.mock
def test_fresh_links_refused_straight_away_fetch_the_listing_once(
    download_many: DownloadMany, tmp_path: Path
) -> None:
    items = six_files()
    for link, _name, _size in items:
        respx.get(link).respond(403)
        respx.get(link.replace("secret=first", "secret=fresh")).respond(403)
    listing = respx.get(FILES_URL).mock(
        return_value=files_page_of(
            [
                {
                    "link": link.replace("secret=first", "secret=fresh"),
                    "file_name": name,
                    "file_size_bytes": size,
                }
                for link, name, size in items
            ]
        )
    )

    results = download_many(tmp_path, items)

    assert results == [False] * 6
    assert listing.call_count == 1


def test_a_link_refused_long_after_its_page_was_fetched_fetches_it_again() -> None:
    # Links that age out between refreshes are still refreshed.
    now = [0.0]
    cache = FreshLinkCache(clock=lambda: now[0])
    pages = iter(
        [
            {"download_links": [{"link": FRESH_LINK, "file_name": FILE_NAME}]},
            {"download_links": [{"link": f"{FRESH_LINK}2", "file_name": FILE_NAME}]},
        ]
    )
    fetches: list[int] = []

    def fetch_page(page_num: int) -> Any:
        fetches.append(page_num)
        return next(pages)

    def refresh(refused_link: str) -> str | None:
        return cache.fresh_link(
            page_num=1,
            file_name=FILE_NAME,
            listed_modified_at=None,
            refused_link=refused_link,
            fetch_page=fetch_page,
        )

    assert refresh(LINK) == FRESH_LINK
    now[0] = FRESH_LINK_REFUSED_WINDOW_SECONDS + 1
    assert refresh(FRESH_LINK) == f"{FRESH_LINK}2"
    assert fetches == [1, 1]

    # Refused again straight after that fetch: that file fails without fetching
    # the page again, but the page isn't given up on for its other files.
    with pytest.raises(LinkRefreshError):
        refresh(f"{FRESH_LINK}2")
    assert refresh(LINK) == f"{FRESH_LINK}2"
    assert fetches == [1, 1]


@respx.mock
def test_speed_test_error_has_no_url_secret() -> None:
    link = "https://api.deweydata.io/api/v1/external/data/download/abc?secret=first"
    respx.get(link).respond(503)

    with httpx.Client() as client, pytest.raises(RuntimeError) as excinfo:
        run_download_speed_test(client, link, num_downloads=1)

    assert "HTTP 503" in str(excinfo.value)
    assert_no_secret(*exception_texts(excinfo.value))


@respx.mock
def test_one_refused_fresh_link_doesnt_fail_the_pages_other_files(
    download_many: DownloadMany, tmp_path: Path
) -> None:
    # Only the listing being denied says the key lost access; one file's fresh
    # link being refused says something about that file.
    items = six_files()
    for index, (link, _name, _size) in enumerate(items):
        respx.get(link).respond(403)
        fresh_link = link.replace("secret=first", "secret=fresh")
        if index == 0:
            respx.get(fresh_link).respond(403)
        else:
            respx.get(fresh_link).respond(200, content=CONTENT)
    listing = respx.get(FILES_URL).mock(
        return_value=files_page_of(
            [
                {
                    "link": link.replace("secret=first", "secret=fresh"),
                    "file_name": name,
                    "file_size_bytes": size,
                }
                for link, name, size in items
            ]
        )
    )

    results = download_many(tmp_path, items)

    assert results.count(True) == 5
    assert results[0] is False
    assert listing.call_count == 1


# --- The temporary file of a replaced file is never wider than the file ------------


class ModeCheckingStream(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A body that records the temporary file's mode once its first bytes are
    written."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.modes: list[int] = []

    def _record(self) -> None:
        for path in self.directory.iterdir():
            if path.name.endswith(".part"):
                self.modes.append(stat.S_IMODE(path.stat().st_mode))

    def __iter__(self) -> Iterator[bytes]:
        yield CONTENT[:100]
        self._record()
        yield CONTENT[100:]

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield CONTENT[:100]
        self._record()
        yield CONTENT[100:]


@respx.mock
@pytest.mark.parametrize(("existing_mode", "expected"), [(0o600, 0o600), (None, 0o644)])
def test_temporary_file_has_the_final_mode_before_any_data(
    download: Download,
    tmp_path: Path,
    umask_022: None,
    existing_mode: int | None,
    expected: int,
) -> None:
    if existing_mode is not None:
        existing = tmp_path / FILE_NAME
        existing.write_bytes(b"older")
        existing.chmod(existing_mode)
    stream = ModeCheckingStream(tmp_path)
    respx.get(LINK).mock(
        return_value=httpx.Response(
            200, headers={"Content-Length": str(len(CONTENT))}, stream=stream
        )
    )

    assert download(tmp_path, replace_mismatched=True) is True
    assert stream.modes == [expected]
    assert stat.S_IMODE((tmp_path / FILE_NAME).stat().st_mode) == expected


# --- No URL in logs or tracebacks ---------------------------------------------------


@respx.mock
@pytest.mark.parametrize("httpx_level", [None, logging.INFO, logging.DEBUG])
def test_http_logs_have_no_url_secret(
    download: Download,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    httpx_level: int | None,
) -> None:
    # httpx logs each request's URL at INFO. With the root logger at DEBUG, and even
    # with httpx's own logger turned up, no URL secret reaches the logs.
    caplog.set_level(logging.DEBUG)
    if httpx_level is not None:
        caplog.set_level(httpx_level, logger="httpx")
        caplog.set_level(httpx_level, logger="httpcore")
    respx.get(LINK).respond(403)
    respx.get(FILES_URL).mock(return_value=files_page(FRESH_LINK))
    respx.get(FRESH_LINK).respond(200, content=CONTENT)

    assert download(tmp_path) is True
    assert_no_secret(caplog.text, *(r.getMessage() for r in caplog.records))


def test_cli_traceback_shows_no_url_secret(tmp_path: Path) -> None:
    # A failed `speed-test` ends in Typer's traceback, which must not print the
    # frames' local variables (the link is one of them).
    env = os.environ | {
        "DEWEY_API_KEY": "dw_0123456789abcdef0123456789abcdef",
        "DEWEY_DOWNLOAD_DIRECTORY": str(tmp_path),
        "COLUMNS": "200",
    }
    env.pop("_TYPER_STANDARD_TRACEBACK", None)
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "deweypy",
            "speed-test",
            "http://127.0.0.1:9/v1/files/some-file?secret=first",
            "1",
        ],
        input="\n",
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )

    assert result.returncode != 0
    assert "Traceback" in result.stdout + result.stderr, "Pre-condition"
    assert_no_secret(result.stdout, result.stderr)


def test_an_existing_file_can_be_replaced_without_fchmod(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Windows has no `os.fchmod` before Python 3.13.
    existing = tmp_path / "data.csv"
    existing.write_bytes(b"old")
    part = tmp_path / "data.part"
    monkeypatch.delattr(os, "fchmod", raising=False)

    with open(part, "wb", opener=partial_file_opener(existing)) as f:
        f.write(b"new")
    part.replace(existing)

    assert existing.read_bytes() == b"new"


def test_windows_never_makes_the_temporary_file_read_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # From Python 3.13, Windows has an `os.fchmod` that sets the read-only
    # attribute, and a read-only file can't be removed there.
    existing = tmp_path / "data.csv"
    existing.write_bytes(b"old")
    existing.chmod(0o444)
    part = tmp_path / "data.part"
    calls: list[int] = []
    monkeypatch.setattr(
        os, "fchmod", lambda fd, mode: calls.append(mode), raising=False
    )
    monkeypatch.setattr(
        "deweypy.download.links._can_set_permission_bits",
        lambda: False,
    )

    with open(part, "wb", opener=partial_file_opener(existing)) as f:
        f.write(b"new")

    assert calls == []
    assert stat.S_IMODE(part.stat().st_mode) & stat.S_IWUSR


def test_can_set_permission_bits_is_off_on_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from deweypy.download import links

    monkeypatch.setattr(links.os, "fchmod", lambda fd, mode: None, raising=False)
    assert links._can_set_permission_bits() is (os.name != "nt")
    monkeypatch.setattr(links.os, "name", "nt")
    assert links._can_set_permission_bits() is False


def test_retry_info_at_the_top_of_a_retry_has_the_previous_failure() -> None:
    from deweypy.download.retries import async_retrying, get_retry_info, sync_retrying

    first_error = httpx.ConnectError("refused")

    def run_sync() -> BaseException | None:
        seen: list[BaseException | None] = []
        for attempt in sync_retrying(FAST_RETRIES):
            with attempt:
                attempt_num, previous = get_retry_info(attempt.retry_state)
                if attempt_num == 1:
                    raise first_error
                seen.append(previous)
        return seen[0]

    async def run_async() -> BaseException | None:
        seen: list[BaseException | None] = []
        async for attempt in async_retrying(FAST_RETRIES):
            with attempt:
                attempt_num, previous = get_retry_info(attempt.retry_state)
                if attempt_num == 1:
                    raise first_error
                seen.append(previous)
        return seen[0]

    assert run_sync() is first_error
    assert asyncio.run(run_async()) is first_error


@respx.mock
def test_sync_retry_message_says_why_and_how_long_it_waited(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tenacity.nap

    sleeps: list[float] = []
    monkeypatch.setattr(tenacity.nap.time, "sleep", sleeps.append)
    respx.get(LINK).mock(
        side_effect=[
            httpx.Response(503, headers={"Retry-After": "7"}),
            httpx.Response(200, content=CONTENT),
        ]
    )

    assert download_sync(tmp_path) is True

    output = " ".join(capsys.readouterr().out.split())
    assert sleeps == [7.0]
    assert (
        f"Retry 2/3 for {FILE_NAME}: HTTP 503 Service Unavailable "
        "(after waiting 7s)" in output
    )


@respx.mock
def test_async_retry_message_says_why_it_retried(tmp_path: Path) -> None:
    respx.get(LINK).mock(
        side_effect=[httpx.Response(503), httpx.Response(200, content=CONTENT)]
    )
    logs: list[Any] = []

    assert download_many_async(
        tmp_path, [(LINK, FILE_NAME, len(CONTENT))], logs=logs
    ) == [True]

    messages = " ".join(repr(log) for log in logs)
    assert "HTTP 503 Service Unavailable (after waiting 0s)" in messages
    assert "Unknown" not in messages


def listing_denied_then_restored() -> respx.Route:
    """The first run's refresh is denied (401); the second run's is allowed."""
    respx.get(LINK).respond(403)
    respx.get(FRESH_LINK).respond(200, content=CONTENT)
    return respx.get(FILES_URL).mock(
        side_effect=[
            files_page(LINK),
            httpx.Response(401),
            files_page(LINK),
            files_page(FRESH_LINK),
        ]
    )


@respx.mock
def test_sync_run_after_a_denied_refresh_fetches_the_listing_again(
    full_download_setup: Path,
) -> None:
    listing = listing_denied_then_restored()
    downloader = DatasetDownloader("some-dataset")
    downloader.retry_config = FAST_RETRIES

    downloader.download()
    assert downloader.last_summary is not None
    assert downloader.last_summary.failed_file_names == (FILE_NAME,)

    downloader.download()
    assert downloader.last_summary.failed_file_names == ()
    assert listing.call_count == 4


@respx.mock
def test_async_run_after_a_denied_refresh_fetches_the_listing_again(
    full_download_setup: Path,
) -> None:
    listing = listing_denied_then_restored()
    downloader = AsyncDatasetDownloader("some-dataset", folder_name="out")
    downloader.retry_config = FAST_RETRIES

    with pytest.raises(BaseExceptionGroup):
        asyncio.run(downloader.download_all())

    asyncio.run(downloader.download_all())
    assert listing.call_count == 4
    [saved] = (full_download_setup / "out").rglob(FILE_NAME)
    assert saved.read_bytes() == CONTENT


def test_403_detail_is_printed_without_url_secrets() -> None:
    from deweypy.download.errors import potentially_augment_error

    request = httpx.Request("GET", LINK)
    for key in ("detail", "message"):
        response = httpx.Response(
            403, json={key: f"Link expired: {LINK}"}, request=request
        )
        printed: list[str] = []
        potentially_augment_error(
            httpx.HTTPStatusError("denied", request=request, response=response),
            outputter=printed.append,
        )
        [line] = printed
        assert "Link expired: <redacted-url>" in line
        assert_no_secret(line)


# URLs that end the old pattern early (an apostrophe, a space or a double quote in
# the path), carry a password, or have no scheme. None may show its query.
AWKWARD_URLS = [
    "https://downloads.deweydata.io/v1/files/report's.csv?signature=TESTVALUE",
    "https://downloads.deweydata.io/v1/files/report'?signature=TESTVALUE",
    "https://downloads.deweydata.io/v1/files/report' s.csv?signature=TESTVALUE",
    "https://downloads.deweydata.io/v1/files/report final.csv?signature=TESTVALUE",
    'https://downloads.deweydata.io/v1/files/report".csv?signature=TESTVALUE',
    "https://downloads.deweydata.io/v1/files/(report).csv?signature=TESTVALUE",
    "https://downloads.deweydata.io/v1/files/a.csv#signature=TESTVALUE",
    "https://user:TESTVALUE@downloads.deweydata.io/v1/files/a.csv",
    "/v1/files/a.csv?expires=1&signature=TESTVALUE",
    # Round 3: an apostrophe in the user info, and one in the query value.
    "https://o'brien:TESTVALUE@example.org/report.csv?signature=DEMO",
    "https://example.org/download?token=prefix'.TESTVALUE",
]

# How the server might quote a URL in its `detail` or `message`.
URL_SETTINGS = [
    "Link expired for '{url}'.",
    'Link expired for "{url}".',
    "Link expired for <{url}>",
    "Link expired for ({url})",
    "Link expired for {url}",
    "Link expired for {url} and {url}, so get a new one",
    "Link expired for {url}\nalso https://example.org/b?sig=DEMO",
]


@pytest.mark.parametrize("setting", URL_SETTINGS)
@pytest.mark.parametrize("url", AWKWARD_URLS)
@pytest.mark.parametrize("key", ["detail", "message"])
def test_403_detail_with_an_awkward_url_shows_no_query(
    url: str, key: str, setting: str
) -> None:
    from deweypy.download.errors import potentially_augment_error

    request = httpx.Request("GET", LINK)
    response = httpx.Response(403, json={key: setting.format(url=url)}, request=request)
    printed: list[str] = []
    potentially_augment_error(
        httpx.HTTPStatusError("denied", request=request, response=response),
        outputter=printed.append,
    )
    [line] = printed
    assert "TESTVALUE" not in line
    assert "DEMO" not in line
    assert "signature" not in line
    assert "brien" not in line
    assert line.startswith("[red]403 (Not Permitted) More Info: Link expired for ")


@pytest.mark.parametrize(
    "url",
    [
        "https://o'brien:TESTVALUE@example.org/report.csv?signature=DEMO",
        "https://example.org/download?token=prefix'.TESTVALUE",
        "https://downloads.deweydata.io/v1/files/report's.csv?signature=TESTVALUE",
    ],
)
@pytest.mark.parametrize("key", ["detail", "message"])
def test_403_detail_from_an_httpx_url_is_redacted_whole(url: str, key: str) -> None:
    # The reviewers' cases, as the server would quote the URL httpx requested.
    from deweypy.download.errors import potentially_augment_error

    request = httpx.Request("GET", httpx.URL(url))
    response = httpx.Response(
        403, json={key: f"Link expired: {request.url}"}, request=request
    )
    printed: list[str] = []
    potentially_augment_error(
        httpx.HTTPStatusError("denied", request=request, response=response),
        outputter=printed.append,
    )
    assert printed == [
        "[red]403 (Not Permitted) More Info: Link expired: <redacted-url>[/red]"
    ]


def test_403_detail_from_an_httpx_url_with_an_apostrophe_shows_no_query() -> None:
    # The reviewer's case: the server quotes the URL httpx requested.
    from deweypy.download.errors import potentially_augment_error

    url = httpx.URL(
        "https://downloads.deweydata.io/v1/files/report's.csv?signature=TESTVALUE"
    )
    request = httpx.Request("GET", url)
    for key in ("detail", "message"):
        response = httpx.Response(
            403, json={key: f"Link expired: {url}"}, request=request
        )
        printed: list[str] = []
        potentially_augment_error(
            httpx.HTTPStatusError("denied", request=request, response=response),
            outputter=printed.append,
        )
        [line] = printed
        assert "TESTVALUE" not in line
        assert (
            line
            == "[red]403 (Not Permitted) More Info: Link expired: <redacted-url>[/red]"
        )


def test_redact_urls_takes_a_url_to_the_next_whitespace() -> None:
    # A quote or full stop after a URL can't be told from one inside it, so it goes
    # with the URL; the text around it is kept.
    assert redact_urls(f"for url '{LINK}'. Try again") == (
        "for url '<redacted-url> Try again"
    )
    assert redact_urls("see https://example.com and what? ok") == (
        "see <redacted-url> and what? ok"
    )
    assert redact_urls(f"ends with {LINK}") == "ends with <redacted-url>"
    assert redact_urls("no URL here") == "no URL here"
    # A `key=value` outside a URL is redacted too.
    assert redact_urls("retry with token=TESTVALUE later") == (
        "retry with <redacted> later"
    )


@respx.mock
def test_retry_after_a_dropped_connection_can_replace_a_read_only_file(
    download: Download, tmp_path: Path
) -> None:
    # The first attempt's temporary file takes the read-only mode before the
    # connection drops; the retry must still be able to write its own.
    existing = tmp_path / FILE_NAME
    existing.write_bytes(b"older")
    existing.chmod(0o444)
    respx.get(LINK).mock(
        side_effect=[dropped_connection(), httpx.Response(200, content=CONTENT)]
    )

    saved = download(tmp_path, replace_mismatched=True)

    if os.name == "nt":
        # Windows can't replace a read-only file, so the download fails, but the
        # old file stays as it was and no temporary file is left behind.
        assert saved is False
        assert existing.read_bytes() == b"older"
        assert [p.name for p in tmp_path.iterdir()] == [FILE_NAME]
    else:
        assert saved is True
        assert_saved(tmp_path)
        assert stat.S_IMODE(existing.stat().st_mode) == 0o444


# --- Datasets sharing the sync download folder --------------------------------------
#
# `dewey download` saves every dataset under `<download directory>/dataset-slug/`,
# as versions before 0.9.0 did, so two datasets with a file of the same name meet
# there. A different file already in the folder is kept unless the user asks for it
# to be replaced.

SHARED_NAME = "data.csv"
CLI_API_KEY = "test-api-key-0123456789abcdef"


@pytest.fixture
def cli_context(monkeypatch: pytest.MonkeyPatch) -> None:
    """Put back whatever the CLI sets on `main_context` once the test is done."""
    for name in (
        "entrypoint",
        "_api_key",
        "api_key_source",
        "api_key_repr_preview",
        "_download_directory",
        "download_directory_source",
        "download_directory_repr_preview",
    ):
        monkeypatch.setattr(main_context, name, getattr(main_context, name))


def offer(
    dataset_id: str, content: bytes, *, size: int | None | str = "listed"
) -> respx.Route:
    """Mock `dataset_id` as listing one file, `SHARED_NAME`, with `content`.

    Returns the route for the file itself. `size` is the listed size: the
    content's length by default, or `None` for no listed size.
    """
    base = f"https://api.deweydata.io/api/v1/external/data/{dataset_id}"
    respx.get(f"{base}/metadata").respond(
        json={
            "partition_column": None,
            "partition_aggregation": None,
            "total_files": 1,
            "total_size": len(content),
        }
    )
    link = f"https://downloads.deweydata.io/v1/files/{dataset_id}?secret=first"
    item: dict[str, Any] = {"link": link, "file_name": SHARED_NAME}
    if size is not None:
        item["file_size_bytes"] = len(content) if size == "listed" else size
    respx.get(f"{base}/files").mock(return_value=files_page_of([item]))
    return respx.get(link).respond(200, content=content)


def run_cli(root: Path, dataset_id: str, *extra: str) -> Any:
    from typer.testing import CliRunner

    from deweypy.app import app

    return CliRunner().invoke(
        app,
        [
            "--api-key",
            CLI_API_KEY,
            "--download-directory",
            str(root),
            "download",
            dataset_id,
            "--max-retries",
            "1",
            *extra,
        ],
    )


def cli_output(result: Any) -> str:
    return " ".join(result.output.split())


@respx.mock
def test_sync_cli_keeps_another_datasets_file_across_runs(
    tmp_path: Path, cli_context: None
) -> None:
    root = tmp_path / "downloads"
    shared = root / "dataset-slug" / SHARED_NAME
    route_a = offer("dataset-a", b"aaa")
    route_b = offer("dataset-b", b"bbbb")
    route_c = offer("dataset-c", b"cccc")

    first = run_cli(root, "dataset-a")
    assert first.exit_code == 0, first.output
    assert shared.read_bytes() == b"aaa"

    # Dataset B lists a different `data.csv`: A's copy is kept, B's isn't fetched,
    # and the run fails and says how to keep both or replace it.
    second = run_cli(root, "dataset-b")
    assert second.exit_code == 1, second.output
    assert shared.read_bytes() == b"aaa"
    assert route_b.call_count == 0
    output = cli_output(second)
    assert f"Not saving {SHARED_NAME}" in output
    assert "1 of 1 files were not saved" in output
    assert "dewey --download-directory <new folder> download dataset-b" in output
    assert "--replace-mismatched" in output
    assert "Data is downloaded!" not in output
    assert_no_secret(output)

    # Dataset C too, in a later run.
    third = run_cli(root, "dataset-c")
    assert third.exit_code == 1, third.output
    assert shared.read_bytes() == b"aaa"
    assert route_c.call_count == 0
    assert route_a.call_count == 1

    # A fresh download directory keeps both.
    fresh_root = tmp_path / "dataset-b-downloads"
    fourth = run_cli(fresh_root, "dataset-b")
    assert fourth.exit_code == 0, fourth.output
    assert (fresh_root / "dataset-slug" / SHARED_NAME).read_bytes() == b"bbbb"
    assert shared.read_bytes() == b"aaa"
    assert sorted(p.name for p in shared.parent.iterdir()) == [SHARED_NAME]


@respx.mock
def test_sync_cli_replace_mismatched_replaces_the_existing_file(
    tmp_path: Path, cli_context: None
) -> None:
    root = tmp_path / "downloads"
    shared = root / "dataset-slug" / SHARED_NAME
    offer("dataset-a", b"aaa")
    route_b = offer("dataset-b", b"bbbb")
    route_c = offer("dataset-c", b"cccc")

    assert run_cli(root, "dataset-a").exit_code == 0
    replaced = run_cli(root, "dataset-b", "--replace-mismatched")
    assert replaced.exit_code == 0, replaced.output
    assert shared.read_bytes() == b"bbbb"
    assert route_b.call_count == 1
    assert sorted(p.name for p in shared.parent.iterdir()) == [SHARED_NAME]

    # A file of the listed size counts as already saved, as it did before 0.9.0:
    # the size is all there is to compare.
    same_size = run_cli(root, "dataset-c")
    assert same_size.exit_code == 0, same_size.output
    assert shared.read_bytes() == b"bbbb"
    assert route_c.call_count == 0


@respx.mock
def test_sync_keeps_an_existing_file_when_the_listing_has_no_size(
    full_download_setup: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    shared = full_download_setup / "dataset-slug" / FILE_NAME
    shared.parent.mkdir()
    shared.write_bytes(b"another dataset's file")
    respx.get(FILES_URL).mock(
        return_value=files_page_of([{"link": LINK, "file_name": FILE_NAME}])
    )
    route = respx.get(LINK).respond(200, content=CONTENT)

    summary = sync_full_download(full_download_setup)

    assert summary == DownloadSummary(
        files_listed=1,
        successful_downloads=0,
        failed_file_names=(FILE_NAME,),
        conflicting_file_names=(FILE_NAME,),
    )
    assert shared.read_bytes() == b"another dataset's file"
    assert route.call_count == 0
    output = " ".join(capsys.readouterr().out.split())
    assert "no size, so it can't be checked" in output
    assert "failed to download. Run the download again" not in output


@respx.mock
def test_sync_replaces_a_file_it_saved_earlier_in_the_same_run(
    tmp_path: Path,
) -> None:
    # Without a listed size, a file this downloader saved in this run is its own,
    # so it may be saved again; another downloader's run keeps it.
    route = respx.get(LINK).respond(200, content=CONTENT)
    downloader = DatasetDownloader("some-dataset")
    item: Item = (LINK, FILE_NAME, None)

    assert download_many_sync(tmp_path, [item], downloader=downloader) == [True]
    assert download_many_sync(tmp_path, [item], downloader=downloader) == [True]
    assert route.call_count == 2
    assert_saved(tmp_path)

    assert download_many_sync(tmp_path, [item]) == [False]
    assert route.call_count == 2
    assert_saved(tmp_path)


def test_download_command_passes_replace_mismatched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[bool] = []

    def record(self: DatasetDownloader) -> None:
        seen.append(self.replace_mismatched)

    monkeypatch.setattr(DatasetDownloader, "download", record)
    common: dict[str, Any] = {
        "partition_key_after": None,
        "partition_key_before": None,
        "skip_existing": True,
        "max_retries": 1,
    }
    download_command("some-dataset", **common)
    download_command("some-dataset", **common, replace_mismatched=True)
    assert seen == [False, True]


# --- Another process saving the same file during a download -------------------------
#
# Two `dewey download` runs into the same folder can both find a file missing, both
# download it, and finish one after the other. Without permission to replace, the one
# that finishes second must keep the first one's file.

OTHER_LINK = "https://downloads.deweydata.io/v1/files/other-file?secret=other"


@pytest.fixture(params=["hard-link", "link-refused", "no-link"])
def link_support(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> str:
    """Hard links work, are refused by the file system (FAT, some shares), or
    don't exist on the platform. The last two use the exclusive-create fallback."""
    if request.param == "link-refused":

        def refuse(src: object, dst: object) -> None:
            raise OSError(errno.EPERM, "Operation not permitted")

        monkeypatch.setattr(os, "link", refuse)
    elif request.param == "no-link":
        monkeypatch.delattr(os, "link")
    return cast(str, request.param)


def save_meanwhile(path: Path, content: bytes, response: httpx.Response) -> Any:
    """A side effect that saves `content` at `path`, as another process finishing
    first would, and then answers with `response`."""

    def side_effect(request: httpx.Request) -> httpx.Response:
        path.write_bytes(content)
        return response

    return side_effect


@respx.mock
def test_sync_keeps_a_file_another_downloader_saved_during_the_download(
    tmp_path: Path, link_support: str
) -> None:
    # The reviewer's ordering: B finds no file, then A saves its file while B is
    # downloading. B must report a conflict and keep A's bytes.
    a_results: list[list[bool]] = []

    def a_finishes_first(request: httpx.Request) -> httpx.Response:
        a_results.append(download_many_sync(tmp_path, [(OTHER_LINK, FILE_NAME, 3)]))
        return httpx.Response(200, content=b"bbbb")

    respx.get(OTHER_LINK).respond(200, content=b"aaa")
    respx.get(LINK).mock(side_effect=a_finishes_first)
    downloader_b = DatasetDownloader("some-dataset")

    results = download_many_sync(
        tmp_path, [(LINK, FILE_NAME, 4)], downloader=downloader_b
    )

    assert a_results == [[True]]
    assert results == [False]
    assert (tmp_path / FILE_NAME).read_bytes() == b"aaa"
    assert [p.name for p in tmp_path.iterdir()] == [FILE_NAME]
    assert downloader_b._conflicting_file_names == [FILE_NAME]
    assert tmp_path / FILE_NAME not in downloader_b._saved_this_run


@respx.mock
def test_sync_cli_reports_a_file_saved_by_another_run_as_a_conflict(
    tmp_path: Path, cli_context: None, link_support: str
) -> None:
    root = tmp_path / "downloads"
    shared = root / "dataset-slug" / SHARED_NAME
    route_b = offer("dataset-b", b"bbbb")
    route_b.mock(
        side_effect=save_meanwhile(shared, b"aaa", httpx.Response(200, content=b"bbbb"))
    )

    result = run_cli(root, "dataset-b")

    assert result.exit_code == 1, result.output
    assert shared.read_bytes() == b"aaa"
    assert sorted(p.name for p in shared.parent.iterdir()) == [SHARED_NAME]
    output = cli_output(result)
    assert "was saved by another download while this one ran" in output
    assert "1 of 1 files were not saved" in output
    assert "--replace-mismatched" in output
    assert "Data is downloaded!" not in output


@respx.mock
def test_sync_counts_a_matching_file_saved_meanwhile_as_downloaded(
    tmp_path: Path, link_support: str
) -> None:
    # Another run of the same dataset saved the same file first: it has the listed
    # size, so it counts as downloaded, as it would have before the download.
    respx.get(LINK).mock(
        side_effect=save_meanwhile(
            tmp_path / FILE_NAME, CONTENT, httpx.Response(200, content=CONTENT)
        )
    )
    downloader = DatasetDownloader("some-dataset")

    assert download_many_sync(
        tmp_path, [(LINK, FILE_NAME, len(CONTENT))], downloader=downloader
    ) == [True]
    assert_saved(tmp_path)
    assert downloader._conflicting_file_names == []


@respx.mock
@pytest.mark.parametrize(
    ("skip_existing", "replace_mismatched"),
    [(True, True), (False, False)],
    ids=["replace-mismatched", "no-skip-existing"],
)
def test_sync_replaces_a_file_saved_meanwhile_when_asked_to(
    tmp_path: Path, skip_existing: bool, replace_mismatched: bool
) -> None:
    respx.get(LINK).mock(
        side_effect=save_meanwhile(
            tmp_path / FILE_NAME, b"aaa", httpx.Response(200, content=CONTENT)
        )
    )

    assert download_many_sync(
        tmp_path,
        [(LINK, FILE_NAME, len(CONTENT))],
        skip_existing=skip_existing,
        replace_mismatched=replace_mismatched,
    ) == [True]
    assert_saved(tmp_path)


def test_place_without_replacing_fallback_removes_its_placeholder_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from deweypy.download.links import place_without_replacing

    monkeypatch.delattr(os, "link")

    def fail(src: object, dst: object) -> None:
        raise PermissionError(errno.EACCES, "denied")

    monkeypatch.setattr(os, "replace", fail)
    part = tmp_path / ".part"
    part.write_bytes(CONTENT)
    final = tmp_path / FILE_NAME

    with pytest.raises(PermissionError):
        place_without_replacing(part, final)
    assert not final.exists()
    assert part.read_bytes() == CONTENT


def test_place_without_replacing_raises_other_link_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only "hard links aren't supported" falls back; a full disk is an error.
    from deweypy.download.links import place_without_replacing

    def no_space(src: object, dst: object) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(os, "link", no_space)
    part = tmp_path / ".part"
    part.write_bytes(CONTENT)

    with pytest.raises(OSError, match="No space"):
        place_without_replacing(part, tmp_path / FILE_NAME)
    assert [p.name for p in tmp_path.iterdir()] == [".part"]


@pytest.mark.parametrize("existing", ["file", "dangling-symlink"])
def test_place_without_replacing_keeps_what_is_there(
    tmp_path: Path, link_support: str, existing: str
) -> None:
    from deweypy.download.links import place_without_replacing

    part = tmp_path / ".part"
    part.write_bytes(CONTENT)
    final = tmp_path / FILE_NAME
    if existing == "file":
        final.write_bytes(b"winner")
    else:
        try:
            final.symlink_to(tmp_path / "missing")
        except OSError:
            pytest.skip("symlinks unavailable")

    assert place_without_replacing(part, final) is False
    assert part.read_bytes() == CONTENT
    if existing == "file":
        assert final.read_bytes() == b"winner"
    else:
        assert final.is_symlink()

    final.unlink()
    assert place_without_replacing(part, final) is True
    assert final.read_bytes() == CONTENT
    assert not part.exists()
