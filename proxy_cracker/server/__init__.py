"""Async server package."""

from .config import ServerSettings, load_settings


def create_app(*args, **kwargs):
    from .app import create_app as _create_app

    return _create_app(*args, **kwargs)


__all__ = ["ServerSettings", "create_app", "load_settings"]
