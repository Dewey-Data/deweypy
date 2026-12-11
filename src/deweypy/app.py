from __future__ import annotations

import typer

# Tracebacks never show local variables: download links, with their secrets, are
# among them.
app = typer.Typer(pretty_exceptions_show_locals=False)
