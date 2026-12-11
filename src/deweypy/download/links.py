from __future__ import annotations

from pathlib import PurePath

import httpx

from deweypy.download.types import GetFilesDict

# How many times one file may get a fresh link after its link is refused.
MAX_LINK_REFRESHES: int = 2


def partial_file_path[P: PurePath](path: P) -> P:
    """Where a file is written while it downloads.

    It is renamed to `path` only once it is complete, so an error page or a partial
    download never sits under the final name.
    """
    return path.with_name(f"{path.name}.part")


def is_refused_link_error(exception: BaseException) -> bool:
    """Whether a download failed because its link was refused (HTTP 403).

    Download links and the storage URLs they redirect to expire, and an expired one
    answers 403. A fresh link from the file listing fixes that.
    """
    return (
        isinstance(exception, httpx.HTTPStatusError)
        and exception.response.status_code == 403
    )


def find_link(page: GetFilesDict, file_name: str) -> str | None:
    """Find the link for `file_name` in one page of the file listing."""
    for download_link_info in page["download_links"]:
        if download_link_info["file_name"] == file_name:
            return download_link_info["link"]
    return None
