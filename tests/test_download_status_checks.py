from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from threading import Lock
from typing import Any, TypeAlias, cast

import httpx
import pytest
import respx
from aiopath import AsyncPath
from rich.progress import Progress

from deweypy.context import main_context
from deweypy.download.asynchronous import (
    AsyncDatasetDownloader,
    DownloadSingleFileInfo,
)
from deweypy.download.retries import RetryConfig
from deweypy.download.synchronous import DatasetDownloader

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


def download_sync(tmp_path: Path, *, link: str = LINK) -> bool:
    downloader = DatasetDownloader("some-dataset")
    downloader.retry_config = FAST_RETRIES
    progress = Progress()
    overall_task = progress.add_task("Overall", total=len(CONTENT), filename="All")
    *_, success = downloader._download_single_file(
        (link, FILE_NAME, len(CONTENT), tmp_path / FILE_NAME, 1, 1),
        progress,
        overall_task,
        Lock(),
    )
    return success


class RecordingQueue:
    def __init__(self) -> None:
        self.items: list[Any] = []

    async def put(self, item: Any) -> None:
        self.items.append(item)


def download_async(tmp_path: Path, *, link: str = LINK) -> bool:
    downloader = AsyncDatasetDownloader("some-dataset")
    downloader.retry_config = FAST_RETRIES

    async def run() -> None:
        async with (
            httpx.AsyncClient() as client_for_dewey,
            httpx.AsyncClient() as client_for_file_platform,
        ):
            await downloader._download_single_file(
                client_for_dewey=client_for_dewey,
                client_for_file_platform=client_for_file_platform,
                info=DownloadSingleFileInfo(
                    link=link,
                    original_file_name=FILE_NAME,
                    file_size_bytes=len(CONTENT),
                    new_file_path=AsyncPath(tmp_path / FILE_NAME),
                    page_num=1,
                    record_num=1,
                ),
                log_queue=cast(Any, RecordingQueue()),
                overall_queue_key="overall",
                page_fetch_counter={1: []},
            )

    try:
        asyncio.run(run())
    except Exception:
        return False
    return True


@pytest.fixture(params=["sync", "async"])
def download(request: pytest.FixtureRequest) -> Download:
    return download_sync if request.param == "sync" else download_async


def files_page(link: str | None) -> httpx.Response:
    links = []
    if link is not None:
        links.append(
            {"link": link, "file_name": FILE_NAME, "file_size_bytes": len(CONTENT)}
        )
    return httpx.Response(200, json={"download_links": links, "total_pages": 1})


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
