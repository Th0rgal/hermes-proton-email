"""Hermes Proton Mail platform plugin."""

# Hermes imports a plugin as a package. The fallback also makes direct
# ``python -m pytest`` execution from a checked-out plugin repository work.
try:
    from .adapter import register
except ImportError:  # pragma: no cover - exercised by direct file loading
    from adapter import register

__all__ = ["register"]
