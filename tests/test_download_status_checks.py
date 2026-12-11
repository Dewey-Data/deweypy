from __future__ import annotations

import asyncio
import gzip
import threading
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
from deweypy.download.links import AmbiguousFileNameError, partial_file_path
from deweypy.download.retries import RetryConfig
from deweypy.download.synchronous import DatasetDownloader, DownloadSummary
from deweypy.main import download as download_command

FILES_URL = "https://api.deweydata.io/api/v1/external/data/some-dataset/files"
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
    tmp_path: Path, items: list[Item], *, skip_existing: bool = True
) -> list[bool]:
    """Download `items` at the same time, on threads of one downloader."""
    downloader = DatasetDownloader("some-dataset", skip_existing=skip_existing)
    downloader.retry_config = FAST_RETRIES
    progress = Progress()
    overall_task = progress.add_task("Overall", total=None, filename="All")
    progress_lock = Lock()

    def download_one(index: int, item: Item) -> bool:
        link, file_name, size = item
        *_, success = downloader._download_single_file(
            (link, file_name, size, tmp_path / file_name, 1, index + 1),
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
    tmp_path: Path, items: list[Item], *, skip_existing: bool = True
) -> list[bool]:
    """Download `items` at the same time, as tasks of one downloader."""
    downloader = AsyncDatasetDownloader("some-dataset", skip_existing=skip_existing)
    downloader.retry_config = FAST_RETRIES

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
                        ),
                        log_queue=cast(Any, RecordingQueue()),
                        overall_queue_key="overall",
                        page_fetch_counter={1: []},
                    )
                except Exception:
                    return False
                return True

            return list(
                await asyncio.gather(
                    *(download_one(index, item) for index, item in enumerate(items))
                )
            )

    return asyncio.run(run())


def download_sync(
    tmp_path: Path,
    *,
    link: str = LINK,
    size: int | None = len(CONTENT),
    skip_existing: bool = True,
) -> bool:
    [success] = download_many_sync(
        tmp_path, [(link, FILE_NAME, size)], skip_existing=skip_existing
    )
    return success


def download_async(
    tmp_path: Path,
    *,
    link: str = LINK,
    size: int | None = len(CONTENT),
    skip_existing: bool = True,
) -> bool:
    [success] = download_many_async(
        tmp_path, [(link, FILE_NAME, size)], skip_existing=skip_existing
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
    respx.get(LINK).respond(403)
    listing = respx.get(FILES_URL).mock(return_value=files_page(FRESH_LINK))
    fresh = respx.get(FRESH_LINK).respond(403)

    assert download(tmp_path) is False
    assert_nothing_saved(tmp_path)
    assert listing.call_count == 2
    assert fresh.call_count == 2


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
def test_sync_redownloads_a_saved_error_page(tmp_path: Path) -> None:
    # Older versions saved error pages under the final name. With `skip_existing`,
    # a file of the wrong size is downloaded again instead of being kept.
    (tmp_path / FILE_NAME).write_text("<Error><Code>AccessDenied</Code></Error>")
    respx.get(LINK).respond(200, content=CONTENT)

    assert download_sync(tmp_path) is True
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
    assert first.name.startswith(f".{FILE_NAME}.") and first.name.endswith(".part")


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
    leftover = tmp_path / f".{FILE_NAME}.0123456789abcdef.part"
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
    return downloader.download()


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

    # With nothing to compare, an existing file counts as complete.
    assert download(tmp_path, size=None) is True
    assert route.call_count == 1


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
