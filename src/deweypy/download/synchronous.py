from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from threading import Lock
from typing import (
    TYPE_CHECKING,
    Any,
    TypeAlias,
    cast,
)

import httpx
from httpx._types import (
    AuthTypes,
    CookieTypes,
    HeaderTypes,
    ProxyTypes,
    RequestContent,
    RequestData,
    RequestFiles,
    TimeoutTypes,
)
from rich import print as rprint
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)

from deweypy.context import MainContext, main_context
from deweypy.download.errors import potentially_augment_error
from deweypy.download.links import (
    IDENTITY_ENCODING_HEADERS,
    MAX_LINK_REFRESHES,
    FreshLinkCache,
    check_download_response,
    check_downloaded_size,
    describe_error,
    is_refused_link_error,
    partial_file_opener,
    partial_file_path,
    place_without_replacing,
)
from deweypy.download.retries import (
    DEFAULT_RETRY_CONFIG,
    RetryConfig,
    describe_wait_limit,
    format_retry_message,
    get_retry_info,
    sync_retrying,
)
from deweypy.download.types import (
    APIMethod,
    DownloadItemDict,
    GetFilesDict,
    GetMetadataDict,
)
from deweypy.user_agent import USER_AGENT

if TYPE_CHECKING:
    import ssl  # pragma: no cover

    from tenacity import RetryCallState  # pragma: no cover


# One file to download: (link, original_file_name, file_size_bytes, new_file_path,
# page_num, record_num, modified_at as first listed).
DownloadTask: TypeAlias = tuple[str, str, int | None, Path, int, int, str | None]


@dataclass(frozen=True, slots=True)
class DownloadSummary:
    """What `DatasetDownloader.download()` did, kept as its `last_summary`."""

    files_listed: int
    successful_downloads: int
    failed_file_names: tuple[str, ...]
    # Files left unsaved because a different file of the same name was already in
    # the folder. They are also in `failed_file_names`.
    conflicting_file_names: tuple[str, ...] = ()

    @property
    def failed_downloads(self) -> int:
        return len(self.failed_file_names)


class DatasetDownloader:
    DEFAULT_MAX_RETRIES: int = 10

    def __init__(
        self,
        identifier: str,
        *,
        partition_key_after: str | None = None,
        partition_key_before: str | None = None,
        skip_existing: bool = True,
        max_retries: int | None = None,
        replace_mismatched: bool = False,
    ):
        """
        Args:
            skip_existing: Skip a file already saved at the listed size. With
                `False`, every listed file is downloaded again and replaces any
                file of the same name.
            replace_mismatched: With `skip_existing`, replace an existing file whose
                size doesn't match the listing, or that has no listed size to check.
                By default such a file is left as it was and reported as a conflict:
                every dataset downloads into the same folder, so it may be another
                dataset's file.
        """
        self.identifier = identifier
        self.partition_key_after = partition_key_after
        self.partition_key_before = partition_key_before
        self.skip_existing = skip_existing
        self.replace_mismatched = replace_mismatched

        # Configure retry behavior.
        _max_retries = (
            max_retries if max_retries is not None else self.DEFAULT_MAX_RETRIES
        )
        self.retry_config = RetryConfig(max_attempts=_max_retries)
        self._fresh_links = FreshLinkCache()
        # Paths this downloader saved in the current run, which it may replace, and
        # files it refused to save over a different existing file.
        self._run_lock = Lock()
        self._saved_this_run: set[Path] = set()
        self._conflicting_file_names: list[str] = []
        # What the last `download()` did; `None` until one finishes.
        self.last_summary: DownloadSummary | None = None

    @property
    def context(self) -> MainContext:
        return main_context

    @cached_property
    def base_url(self) -> str:
        identifier = self.identifier
        if "api.deweydata.io" in identifier:
            return identifier.removesuffix("/")
        return f"/v1/external/data/{identifier}"

    @cached_property
    def metadata(self) -> GetMetadataDict:
        response = api_request("GET", f"{self.base_url}/metadata")
        return cast(GetMetadataDict, response.json())

    @cached_property
    def sub_folder_path_str(self) -> str:
        # NOTE/TODO: Backend should send Dataset slug.
        return "dataset-slug"

    @property
    def max_workers(self) -> int:
        """Calculate optimal number of worker threads based on CPU count."""
        cpu_count = os.cpu_count() or 1
        # Use at least 2 * cpu_count threads, but cap at 4 threads maximum
        return min(4, max(2 * cpu_count, 2))

    def _download_single_file(
        self,
        download_info: DownloadTask,
        progress: Progress,
        overall_task,
        progress_lock: Lock,
    ) -> tuple[str, str, Path, bool]:
        """Download a single file with progress tracking and retry logic.

        Args:
            download_info: (link, original_file_name, file_size_bytes, new_file_path,
                page_num, record_num, modified_at), `modified_at` as first listed
            progress: Rich Progress instance
            overall_task: Overall progress task ID
            progress_lock: Thread lock for progress updates

        Returns:
            (original_file_name, new_file_name, new_file_path, success)
        """
        (
            link,
            original_file_name,
            file_size_bytes,
            new_file_path,
            page_num,
            record_num,
            modified_at,
        ) = download_info
        new_file_name = original_file_name

        # Skip a file that is already complete. One of another size, or one with no
        # listed size to check, may be something else: an error page saved by an
        # older version, an older version of this file, or another dataset's file,
        # since every dataset downloads into the same folder. It is replaced only
        # if this run saved it or `replace_mismatched` asks for it; otherwise it is
        # left as it was and reported. Without permission to replace, the finished
        # file is also placed so that one saved by another process while this one
        # downloaded is kept (see `place_without_replacing`).
        may_replace = not self.skip_existing or self.replace_mismatched
        if new_file_path.exists() and self.skip_existing:
            existing_size = new_file_path.stat().st_size
            if file_size_bytes is not None and existing_size == file_size_bytes:
                with progress_lock:
                    progress.update(overall_task, advance=file_size_bytes)
                return (original_file_name, new_file_name, new_file_path, True)
            with self._run_lock:
                saved_this_run = new_file_path in self._saved_this_run
            if not (saved_this_run or self.replace_mismatched):
                self._keep_existing_file(
                    original_file_name=original_file_name,
                    new_file_path=new_file_path,
                    file_size_bytes=file_size_bytes,
                    existing_size=existing_size,
                    page_num=page_num,
                    record_num=record_num,
                    saved_meanwhile=False,
                )
                return (original_file_name, new_file_name, new_file_path, False)
            may_replace = True
            rprint(
                f"[yellow](page_num={page_num}, record_num={record_num}) File size "
                f"did not match for file (so re-downloading): "
                f"{original_file_name}[/yellow]"
            )

        part_path = partial_file_path(new_file_path)
        try:
            for refresh_num in range(MAX_LINK_REFRESHES + 1):
                try:
                    self._download_with_retries(
                        link=link,
                        original_file_name=original_file_name,
                        file_size_bytes=file_size_bytes,
                        part_path=part_path,
                        final_path=new_file_path,
                        page_num=page_num,
                        record_num=record_num,
                        progress=progress,
                        overall_task=overall_task,
                        progress_lock=progress_lock,
                    )
                    break
                except httpx.HTTPStatusError as e:
                    if (
                        not is_refused_link_error(e)
                        or refresh_num == MAX_LINK_REFRESHES
                    ):
                        raise
                    rprint(
                        f"[yellow](page_num={page_num}, record_num={record_num}) "
                        f"The link for {original_file_name} was refused (HTTP 403), "
                        f"probably because it expired. Getting a fresh one...[/yellow]"
                    )
                    fresh_link = self._fresh_links.fresh_link(
                        page_num=page_num,
                        file_name=original_file_name,
                        listed_modified_at=modified_at,
                        refused_link=link,
                        fetch_page=self._fetch_files_page,
                    )
                    if fresh_link is None:
                        raise
                    link = fresh_link
            if may_replace:
                part_path.replace(new_file_path)
            elif not place_without_replacing(part_path, new_file_path):
                # Another process saved this file while this one downloaded it.
                existing_size = new_file_path.stat().st_size
                if file_size_bytes is not None and existing_size == file_size_bytes:
                    return (original_file_name, new_file_name, new_file_path, True)
                self._keep_existing_file(
                    original_file_name=original_file_name,
                    new_file_path=new_file_path,
                    file_size_bytes=file_size_bytes,
                    existing_size=existing_size,
                    page_num=page_num,
                    record_num=record_num,
                    saved_meanwhile=True,
                )
                return (original_file_name, new_file_name, new_file_path, False)
            with self._run_lock:
                self._saved_this_run.add(new_file_path)
        except Exception as e:
            # Never print the exception itself: httpx puts the link, secret and all,
            # in its message.
            rprint(
                f"[red]Error downloading {original_file_name}: "
                f"{describe_error(e)}[/red]"
            )
            return (original_file_name, new_file_name, new_file_path, False)
        finally:
            part_path.unlink(missing_ok=True)

        return (original_file_name, new_file_name, new_file_path, True)

    def _keep_existing_file(
        self,
        *,
        original_file_name: str,
        new_file_path: Path,
        file_size_bytes: int | None,
        existing_size: int,
        page_num: int,
        record_num: int,
        saved_meanwhile: bool,
    ) -> None:
        """Report that `new_file_path` was kept rather than replaced, as a conflict."""
        listed = (
            f"{file_size_bytes:,} bytes"
            if file_size_bytes is not None
            else "no size, so it can't be checked"
        )
        when = (
            "was saved by another download while this one ran"
            if saved_meanwhile
            else "already exists"
        )
        rprint(
            f"[red](page_num={page_num}, record_num={record_num}) Not saving "
            f"{original_file_name}: {new_file_path} {when} ({existing_size:,} "
            f"bytes; the listing says {listed}) and may be another dataset's "
            f"file. It was left as it was.[/red]"
        )
        with self._run_lock:
            self._conflicting_file_names.append(original_file_name)

    def _download_with_retries(
        self,
        *,
        link: str,
        original_file_name: str,
        file_size_bytes: int | None,
        part_path: Path,
        final_path: Path,
        page_num: int,
        record_num: int,
        progress: Progress,
        overall_task,
        progress_lock: Lock,
    ) -> None:
        """Download `link` to `part_path`, retrying transient failures.

        Raises `httpx.HTTPStatusError` for an error response, which is never written
        to `part_path`, and `UnexpectedDownloadResponseError` for a response that
        isn't the whole file.
        """
        for attempt in sync_retrying(self.retry_config):
            # Reset progress tracking for each attempt.
            file_task = None
            bytes_advanced: int = 0

            with attempt:
                attempt_num, prev_exception = get_retry_info(attempt.retry_state)
                if attempt_num > 1:
                    # Log retry message.
                    rprint(
                        format_retry_message(
                            attempt=attempt_num,
                            max_attempts=self.retry_config.max_attempts,
                            file_name=original_file_name,
                            exception=prev_exception,
                            page_num=page_num,
                            record_num=record_num,
                            waited_seconds=attempt.retry_state.upcoming_sleep,
                        )
                    )

                # Create individual file task.
                with progress_lock:
                    file_task = progress.add_task(
                        f"Downloading {original_file_name}",
                        total=file_size_bytes,
                        filename=original_file_name,
                    )

                try:
                    with (
                        make_client() as client,
                        client.stream(
                            "GET",
                            link,
                            headers=IDENTITY_ENCODING_HEADERS,
                            follow_redirects=True,
                            timeout=httpx.Timeout(120.0),
                        ) as r,
                    ):
                        # Check the status before writing anything: an error page
                        # (an expired link, a 5xx) or a partial response is not
                        # the file.
                        check_download_response(r)
                        # Write the bytes as stored, without decoding any
                        # `Content-Encoding`, so the file matches its listed size.
                        with open(
                            part_path, "wb", opener=partial_file_opener(final_path)
                        ) as f:
                            for raw_bytes in r.iter_raw():
                                chunk_size = len(raw_bytes)
                                f.write(raw_bytes)
                                bytes_advanced += chunk_size
                                # Update progress bars (thread-safe).
                                with progress_lock:
                                    progress.update(file_task, advance=chunk_size)
                                    progress.update(overall_task, advance=chunk_size)
                    check_downloaded_size(
                        file_name=original_file_name,
                        expected_size=file_size_bytes,
                        received_size=bytes_advanced,
                    )

                    # Remove individual file task when complete.
                    with progress_lock:
                        progress.remove_task(file_task)
                except Exception:
                    # Roll back progress on failure.
                    with progress_lock:
                        if file_task is not None:
                            progress.remove_task(file_task)
                        progress.update(overall_task, advance=-1 * bytes_advanced)
                    # Re-raise to trigger retry.
                    raise

    def _fetch_files_page(self, page_num: int) -> GetFilesDict:
        """Fetch one page of the file listing again, for fresh links."""
        return _fetch_files_page(
            f"{self.base_url}/files",
            params=self._files_query_params() | {"page": page_num},
            retry_config=self.retry_config,
        )

    def _files_query_params(self) -> dict[str, Any]:
        query_params: dict[str, Any] = {}
        if self.partition_key_after:
            query_params["partition_key_after"] = self.partition_key_after
        if self.partition_key_before:
            query_params["partition_key_before"] = self.partition_key_before
        return query_params

    def download(self) -> None:
        """Download every listed file.

        A file that fails is reported and counted, and the other files still
        download. It does not raise for failed files; check `last_summary`
        afterwards (the command line exits with an error when any failed).
        """
        # Start each run with no refreshed pages, so a listing denied in an earlier
        # run (a key since restored, say) is fetched again.
        self._fresh_links = FreshLinkCache()
        with self._run_lock:
            self._saved_this_run = set()
            self._conflicting_file_names = []
        self.last_summary = None
        metadata = self.metadata
        rprint(f"Metadata: {metadata}")

        partition_column = metadata["partition_column"]
        partition_aggregation = metadata["partition_aggregation"]
        rprint(f"Partition column: {partition_column}")
        rprint(f"Partition aggregation: {partition_aggregation}")

        rprint(f"API Key: {main_context.api_key_repr_preview}")

        root_path = self.context.download_directory
        download_directory = root_path / self.sub_folder_path_str
        if not download_directory.exists():
            rprint(f"Creating download directory {download_directory}...")
            download_directory.mkdir(parents=True)

        rprint(f"Downloading to {download_directory}...")

        base_endpoint = (
            f"https://api.deweydata.io/api/v1/external/data/{self.identifier}"
        )
        rprint(f"Base endpoint: {base_endpoint}")

        # `{(page_number, overall_record_number): (original_file_name, new_file_name, full_new_file_path)}`
        downloaded_file_paths: dict[tuple[int, int], tuple[str, str, Path]] = {}

        query_params = self._files_query_params()
        rprint(f"Base query params: {query_params}")

        skip_existing = self.skip_existing
        rprint(f"Skip existing: {skip_existing}")
        if skip_existing:
            rprint(f"Replace mismatched: {self.replace_mismatched}")

        # Get total files and size from metadata for progress tracking
        total_files = metadata["total_files"]
        total_size = metadata["total_size"]

        # Calculate optimal number of worker threads
        max_workers = self.max_workers
        rprint(f"Using {max_workers} worker threads for downloads")

        # Create progress bar
        progress = Progress(
            TextColumn("[bold blue]{task.fields[filename]}", justify="right"),
            BarColumn(bar_width=None),
            "[progress.percentage]{task.percentage:>3.1f}%",
            "•",
            DownloadColumn(),
            "•",
            TransferSpeedColumn(),
            "•",
            TimeRemainingColumn(),
            "•",
            TimeElapsedColumn(),
        )

        # Thread lock for progress updates
        progress_lock = Lock()

        # Collect all download tasks first
        download_tasks: list[DownloadTask] = []
        # Files that can't be downloaded because an earlier listed file is already
        # going to the same path.
        refused_file_names: list[str] = []
        claimed_paths: dict[Path, str] = {}

        current_page_number: int = 1
        current_overall_record_number: int = 1
        rprint("--- Collecting Files ---")

        while True:
            rprint(f"Fetching page {current_page_number}...")
            next_query_params = query_params | {"page": current_page_number}
            response_data = _fetch_files_page(
                f"{self.base_url}/files",
                params=next_query_params,
                retry_config=self.retry_config,
            )
            total_pages: int = response_data["total_pages"]
            rprint(f"Fetched page {current_page_number}...")

            for download_link_info in response_data["download_links"]:
                link: str = download_link_info["link"]
                original_file_name: str = download_link_info["file_name"]
                file_size_bytes: int | None = download_link_info.get("file_size_bytes")
                new_file_name = original_file_name
                new_file_path = download_directory / new_file_name

                # Two listed files can't be written to one path: the first one
                # listed is downloaded and any later one fails.
                if (claimed_by := claimed_paths.get(new_file_path)) is not None:
                    rprint(
                        f"[red]Not downloading {original_file_name} (page "
                        f"{current_page_number}): {claimed_by} is already being "
                        f"saved to {new_file_path}. The listing has more than one "
                        f"file with that name.[/red]"
                    )
                    refused_file_names.append(original_file_name)
                    current_overall_record_number += 1
                    continue
                claimed_paths[new_file_path] = (
                    f"{original_file_name} (page {current_page_number})"
                )

                # Add to download tasks
                download_tasks.append(
                    (
                        link,
                        original_file_name,
                        file_size_bytes,
                        new_file_path,
                        current_page_number,
                        current_overall_record_number,
                        download_link_info.get("modified_at"),
                    )
                )
                current_overall_record_number += 1

            current_page_number += 1
            if current_page_number > total_pages:
                break

        rprint(f"Collected {len(download_tasks)} files to download")

        # Now download files using thread pool
        with progress:
            # Add overall progress task
            overall_task = progress.add_task(
                "Overall Progress", total=total_size, filename="Overall"
            )

            # Track results
            files_processed = len(refused_file_names)
            successful_downloads = 0
            failed_file_names: list[str] = list(refused_file_names)

            # Use ThreadPoolExecutor for concurrent downloads
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                # Submit all download tasks
                future_to_task = {
                    executor.submit(
                        self._download_single_file,
                        task,
                        progress,
                        overall_task,
                        progress_lock,
                    ): task
                    for task in download_tasks
                }

                # Process completed downloads
                for future in as_completed(future_to_task):
                    task = future_to_task[future]
                    (
                        link,
                        original_file_name,
                        file_size_bytes,
                        new_file_path,
                        page_num,
                        record_num,
                        _modified_at,
                    ) = task

                    try:
                        result_file_name, result_new_name, result_path, success = (
                            future.result()
                        )

                        # Update tracking
                        files_processed += 1
                        if success:
                            successful_downloads += 1
                            downloaded_file_paths[(page_num, record_num)] = (
                                result_file_name,
                                result_new_name,
                                result_path,
                            )
                            # For successful downloads, bytes are already tracked in _download_single_file
                        else:
                            failed_file_names.append(original_file_name)

                    except Exception as e:
                        failed_file_names.append(original_file_name)
                        rprint(
                            f"[red]Unexpected error with {original_file_name}: "
                            f"{describe_error(e)}[/red]"
                        )

            # Calculate final stats
            # Note: total_bytes_downloaded is tracked via progress updates, not directly here
            # We can get it from the progress task if needed
            bytes_remaining = total_size - progress.tasks[overall_task].completed

            if failed_file_names:
                rprint("\n[bold red]Download finished with failures.[/bold red]")
            else:
                rprint("\n[bold green]Download Complete![/bold green]")
            rprint(f"Files processed: {files_processed}/{total_files}")
            rprint(f"Successful downloads: {successful_downloads}")
            rprint(f"Failed downloads: {len(failed_file_names)}")
            rprint(f"Bytes downloaded: {int(progress.tasks[overall_task].completed):,}")
            rprint(f"Bytes remaining: {int(bytes_remaining):,}")

        with self._run_lock:
            conflicting_file_names = tuple(self._conflicting_file_names)
        summary = DownloadSummary(
            files_listed=len(download_tasks) + len(refused_file_names),
            successful_downloads=successful_downloads,
            failed_file_names=tuple(failed_file_names),
            conflicting_file_names=conflicting_file_names,
        )
        if conflicting_file_names:
            rprint(
                f"[bold red]{len(conflicting_file_names)} of {summary.files_listed} "
                f"files were not saved because {download_directory} already has a "
                f"different file of the same name, which may belong to another "
                f"dataset (every dataset downloads into that folder). Those files "
                f"were left as they were. To keep both, download this dataset into "
                f"a new, empty folder: dewey --download-directory <new folder> "
                f"download {self.identifier}. To replace them with this dataset's "
                f"files instead, run the same command again with "
                f"--replace-mismatched.[/bold red]"
            )
        other_failures = summary.failed_downloads - len(conflicting_file_names)
        if other_failures:
            rprint(
                f"[bold red]{other_failures} of {summary.files_listed} files failed "
                f"to download. Run the download again to retry them; files already "
                f"saved are skipped.[/bold red]"
            )
        if not summary.failed_file_names:
            rprint("Data is downloaded!")
        self.last_summary = summary


def api_request(
    method: APIMethod,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    content: RequestContent | None = None,
    data: RequestData | None = None,
    files: RequestFiles | None = None,
    json: Any | None = None,
    headers: HeaderTypes | None = None,
    cookies: CookieTypes | None = None,
    auth: AuthTypes | None = None,
    proxy: ProxyTypes | None = None,
    timeout: TimeoutTypes | None = httpx.Timeout(30.0),
    follow_redirects: bool = False,
    verify: ssl.SSLContext | str | bool = True,
    trust_env: bool = True,
    client: httpx.Client | None = None,
    **kwargs: Any,
) -> httpx.Response:
    assert path.startswith("/"), "Current pre-condition"

    if "api.deweydata.io" in path:
        url = path
    else:
        url = f"https://api.deweydata.io/api{path}"

    timeout_to_use = timeout if timeout is not None else httpx.Timeout(30.0)
    headers_to_use: dict[str, str] = {
        "Content-Type": "application/json",
        "User-Agent": USER_AGENT,
        "X-API-Key": main_context.api_key,
        **(headers or {}),  # type: ignore[dict-item]
    }

    _client_to_use = (
        make_client(
            headers=headers_to_use,
            cookies=cookies,
            proxy=proxy,
            timeout=timeout_to_use,
            verify=verify,
            trust_env=trust_env,
        )
        if client is None
        else client
    )

    with _client_to_use if client is None else nullcontext(client) as client_to_use:
        response = client_to_use.request(
            method,
            url,
            params=params,
            content=content,
            data=data,
            files=files,
            json=json,
            headers=headers_to_use,
            cookies=cookies,
            auth=auth,
            follow_redirects=follow_redirects,
            **kwargs,
        )

    try:
        response.raise_for_status()
    except Exception as e:
        potentially_augment_error(e)
        raise

    return response


def make_client(
    *,
    headers: HeaderTypes | None = None,
    cookies: CookieTypes | None = None,
    proxy: ProxyTypes | None = None,
    timeout: TimeoutTypes | None = httpx.Timeout(30.0),
    verify: ssl.SSLContext | str | bool = True,
    trust_env: bool = True,
    **kwargs: Any,
) -> httpx.Client:
    timeout_to_use = timeout if timeout is not None else httpx.Timeout(30.0)
    headers_to_use: dict[str, str] = {
        "User-Agent": USER_AGENT,
        "X-API-Key": main_context.api_key,
        **(headers or {}),  # type: ignore[dict-item]
    }

    return httpx.Client(
        cookies=cookies,
        proxy=proxy,
        verify=verify,
        timeout=timeout_to_use,
        trust_env=trust_env,
        headers=headers_to_use,
        **kwargs,
    )


def _fetch_files_page(
    path: str,
    *,
    params: dict[str, Any],
    retry_config: RetryConfig = DEFAULT_RETRY_CONFIG,
    client: httpx.Client | None = None,
) -> GetFilesDict:
    """Fetch one page of the file listing, retrying transient failures.

    Rate limits (429), server errors (5xx) and network errors are retried.
    """

    def print_retry(retry_state: RetryCallState) -> None:
        attempt, exception = get_retry_info(retry_state)
        reason = type(exception).__name__
        if isinstance(exception, httpx.HTTPStatusError):
            reason = f"HTTP {exception.response.status_code}"
        limit = describe_wait_limit(retry_config)
        limit = f", {limit}" if limit else ""
        rprint(
            f"[yellow]Fetching page {params['page']} failed ({reason}). Retry "
            f"{attempt + 1}/{retry_config.max_attempts} in "
            f"{retry_state.upcoming_sleep:.0f}s{limit}...[/yellow]"
        )

    retrying = sync_retrying(retry_config).copy(before_sleep=print_retry)
    response = retrying(api_request, "GET", path, params=params, client=client)
    return cast(GetFilesDict, response.json())


def get_dataset_files(
    dataset_id: str,
    *,
    partition_key_after: str | None = None,
    partition_key_before: str | None = None,
    client: httpx.Client | None = None,
    to_list: bool = False,
) -> list[DownloadItemDict] | list[str]:
    """Get download items for a specific dataset and page.

    Args:
        dataset_id: The dataset or folder ID
        partition_key_after: Filter for partition keys after this value
        partition_key_before: Filter for partition keys before this value
        client: Optional HTTP client to use
        to_list: Whether to return a list of download links

    Returns:
        List of download item dictionaries or a list of download links
    """
    all_files = []
    page = 1
    while True:
        query_params: dict[str, str | int] = {"page": page}
        if partition_key_after:
            query_params["partition_key_after"] = partition_key_after
        if partition_key_before:
            query_params["partition_key_before"] = partition_key_before

        files_data = _fetch_files_page(
            f"/v1/external/data/{dataset_id}/files",
            params=query_params,
            client=client,
        )

        all_files.extend(files_data["download_links"])

        if files_data["total_pages"] <= page:
            break

        page += 1

    if to_list:
        return [file_item["link"] for file_item in all_files]

    return all_files
