from __future__ import annotations

import httpx
from rich import print as rprint

from deweypy.download.links import redact_urls


def potentially_augment_error(exception: Exception, *, outputter=rprint) -> None:
    # A 403's `detail` can quote the refused link, so any URL in it is redacted.
    o = outputter

    if isinstance(exception, httpx.HTTPStatusError):
        response = exception.response

        if response is not None and response.status_code == 401:
            o("[red]Looks like you might be missing an API Key?[/red]")

        if response is not None and response.status_code == 403:
            try:
                data = response.json()
            except Exception:
                pass
            else:
                if isinstance(data, dict) and "detail" in data:
                    o(
                        "[red]403 (Not Permitted) More Info: "
                        f"{redact_urls(str(data['detail']))}[/red]"
                    )
                elif isinstance(data, dict) and "message" in data:
                    o(
                        "[red]403 (Not Permitted) More Info: "
                        f"{redact_urls(str(data['message']))}[/red]"
                    )
