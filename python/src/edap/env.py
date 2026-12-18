"""Local development environment loading.

The Python entry points load a repo-root `.env` when present (see
`.env.example`). Real process environment variables always win. The Go
services do not read `.env`; export their variables explicitly.
"""
from __future__ import annotations

from dotenv import load_dotenv


def load_env() -> None:
    load_dotenv(override=False)
