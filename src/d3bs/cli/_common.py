"""Shared CLI wiring: the root Typer ``app`` plus small helpers used by
more than one of `platform.py`, `tenant.py`, and `legacy.py`.

PR 3.2 split the former monolithic ``cli.py`` into this package. The
root `app` lives here (not in `__init__.py`) so every sibling module
can import it without a circular import; `__init__.py` is what wires
the sub-apps and commands onto it, in the exact order the original
file did — see that module's docstring for why order matters.
"""

from __future__ import annotations

import typer

from .. import __version__
from ..core.log import setup_logging

app = typer.Typer(
    help="d3bs — stateful graph workflows for AI dev automation.",
    add_completion=False,
    pretty_exceptions_enable=False,
)


def _version_callback(show_version: bool) -> None:
    if show_version:
        typer.echo(__version__)
        raise typer.Exit()


@app.callback()
def _main(
    version: bool = typer.Option(
        False,
        "--version",
        callback=_version_callback,
        is_eager=True,
        help="Show the d3bs version and exit.",
    ),
) -> None:
    """d3bs — stateful graph workflows for AI dev automation."""


def _setup_logging(verbose: bool, log_format: str = "text") -> None:
    setup_logging(verbose=verbose, json_format=(log_format == "json"))
