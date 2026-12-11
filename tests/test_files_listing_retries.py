from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
import tenacity.nap

from deweypy.context import main_context
from deweypy.download.retries import (
    RetryConfig,
    async_retrying,
    get_retry_after_seconds,
    sync_retrying,
)
from deweypy.download.synchronous import DatasetDownloader, get_dataset_files

BASE_URL = "https://api.deweydata.io/api/v1/external/data/some-dataset"
FILES_URL = f"{BASE_URL}/files"


@pytest.fixture(autouse=True)
def api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(main_context, "_api_key", "test-api-key-0123456789abcdef")


@pytest.fixture(autouse=True)
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record the waits between retries instead of sleeping."""
    recorded: list[float] = []
    monkeypatch.setattr(tenacity.nap.time, "sleep", recorded.append)
    return recorded


def files_page(page: int, total_pages: int) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "download_links": [
                {
                    "link": f"https://files.example.com/{page}",
                    "file_name": f"file-{page}.csv",
                    "file_size_bytes": 1,
                }
            ],
            "total_pages": total_pages,
        },
    )


def status_error(headers: dict[str, str], status_code: int = 429) -> Exception:
    request = httpx.Request("GET", FILES_URL)
    response = httpx.Response(status_code, headers=headers, request=request)
    return httpx.HTTPStatusError("failed", request=request, response=response)


@respx.mock
@pytest.mark.parametrize("status_code", [429, 500, 502, 503, 504])
def test_get_dataset_files_retries_and_resumes_on_the_same_page(
    sleeps: list[float], status_code: int
) -> None:
    route = respx.get(FILES_URL).mock(
        side_effect=[
            files_page(1, 2),
            httpx.Response(status_code),
            files_page(2, 2),
        ]
    )

    links = get_dataset_files("some-dataset", to_list=True)

    assert links == ["https://files.example.com/1", "https://files.example.com/2"]
    assert [c.request.url.params["page"] for c in route.calls] == ["1", "2", "2"]
    assert len(sleeps) == 1


@respx.mock
def test_get_dataset_files_waits_at_least_retry_after(sleeps: list[float]) -> None:
    respx.get(FILES_URL).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "37"}),
            files_page(1, 1),
        ]
    )

    assert len(get_dataset_files("some-dataset")) == 1
    assert sleeps == [37.0]


@respx.mock
@pytest.mark.parametrize("status_code", [400, 401, 403, 404])
def test_get_dataset_files_does_not_retry_other_client_errors(
    sleeps: list[float], status_code: int
) -> None:
    route = respx.get(FILES_URL).mock(return_value=httpx.Response(status_code))

    with pytest.raises(httpx.HTTPStatusError):
        get_dataset_files("some-dataset")

    assert route.call_count == 1
    assert sleeps == []


@respx.mock
def test_downloader_listing_uses_its_max_retries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, sleeps: list[float]
) -> None:
    monkeypatch.setattr(main_context, "_download_directory", tmp_path)
    respx.get(f"{BASE_URL}/metadata").respond(
        json={
            "partition_column": None,
            "partition_aggregation": None,
            "total_files": 1,
            "total_size": 1,
        }
    )
    route = respx.get(FILES_URL).mock(return_value=httpx.Response(429))

    with pytest.raises(httpx.HTTPStatusError):
        DatasetDownloader("some-dataset", max_retries=3).download()

    assert route.call_count == 3
    assert len(sleeps) == 2


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({"Retry-After": "5"}, 5.0),
        ({"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"}, 0.0),
        ({"Retry-After": "soon"}, None),
        ({"Retry-After": "-5"}, None),
        # Python 3.12 raises `OverflowError` for this date; 3.13 a `ValueError`.
        ({"Retry-After": "Wed, 21 Oct 99999999999999999999 07:28:00 GMT"}, None),
        ({}, None),
    ],
)
def test_get_retry_after_seconds(
    headers: dict[str, str], expected: float | None
) -> None:
    assert get_retry_after_seconds(status_error(headers)) == expected
    assert get_retry_after_seconds(httpx.ReadTimeout("slow")) is None


def test_get_retry_after_seconds_ignores_dates_that_overflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def overflow(value: str) -> None:
        raise OverflowError("Python int too large to convert to C long")

    monkeypatch.setattr("deweypy.download.retries.parsedate_to_datetime", overflow)
    error = status_error({"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"})
    assert get_retry_after_seconds(error) is None


def test_get_retry_after_seconds_reads_a_future_http_date(time_machine: Any) -> None:
    time_machine.move_to("2026-01-01T00:00:00+00:00", tick=False)
    error = status_error({"Retry-After": "Thu, 01 Jan 2026 00:01:30 GMT"})
    assert get_retry_after_seconds(error) == 90.0


def test_retry_after_is_capped(sleeps: list[float]) -> None:
    def fail() -> None:
        raise status_error({"Retry-After": "86400"})

    with pytest.raises(httpx.HTTPStatusError):
        sync_retrying(RetryConfig(max_attempts=2))(fail)

    assert sleeps == [600.0]


def test_async_retries_also_wait_for_retry_after() -> None:
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    async def fail() -> None:
        raise status_error({"Retry-After": "37"}, 503)

    async def run(call: Callable[[], Any]) -> None:
        await async_retrying(RetryConfig(max_attempts=2)).copy(sleep=sleep)(call)

    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(run(fail))

    assert waits == [37.0]


def test_old_positional_retry_config_still_retries_server_errors(
    sleeps: list[float],
) -> None:
    calls: list[int] = []

    def fail() -> None:
        calls.append(1)
        raise status_error({"Retry-After": "5"}, 503)

    config = RetryConfig(3, 1, 120, (TimeoutError,))
    with pytest.raises(httpx.HTTPStatusError):
        sync_retrying(config)(fail)

    assert config.retryable_exceptions == (TimeoutError,)
    assert len(calls) == 3
    assert len(sleeps) == 2


def test_total_wait_per_call_is_capped(sleeps: list[float]) -> None:
    calls: list[int] = []

    def fail() -> None:
        calls.append(1)
        raise status_error({"Retry-After": "600"})

    with pytest.raises(httpx.HTTPStatusError):
        sync_retrying(RetryConfig(max_attempts=10))(fail)

    # Three full 10-minute waits use up the 30 minutes; no fourth retry.
    assert sleeps == [600.0, 600.0, 600.0]
    assert len(calls) == 4


def test_last_wait_is_shortened_to_fit_the_total(sleeps: list[float]) -> None:
    def fail() -> None:
        raise status_error({"Retry-After": "400"})

    config = RetryConfig(max_attempts=10, max_total_wait_seconds=1000.0)
    with pytest.raises(httpx.HTTPStatusError):
        sync_retrying(config)(fail)

    assert sleeps == [400.0, 400.0, 200.0]


def test_total_wait_can_be_unlimited(sleeps: list[float]) -> None:
    def fail() -> None:
        raise status_error({"Retry-After": "600"})

    config = RetryConfig(max_attempts=5, max_total_wait_seconds=None)
    with pytest.raises(httpx.HTTPStatusError):
        sync_retrying(config)(fail)

    assert sleeps == [600.0] * 4


@respx.mock
def test_listing_retry_message_says_when_it_gives_up(
    capsys: pytest.CaptureFixture[str],
) -> None:
    respx.get(FILES_URL).mock(
        side_effect=[
            httpx.Response(503, headers={"Retry-After": "37"}),
            files_page(1, 1),
        ]
    )

    get_dataset_files("some-dataset")

    output = " ".join(capsys.readouterr().out.split())
    assert "Fetching page 1 failed (HTTP 503). Retry 2/10 in 37s" in output
    assert "giving up after 30 minutes of waiting" in output
