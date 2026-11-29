"""Windows-only retry adapter for atomic ITKD manifest publication.

Never deletes the destination, bypasses ACLs, or modifies the original kernel.
"""
import os
import time
from contextlib import contextmanager
from unittest.mock import patch

_RETRYABLE = {5, 32, 33}  # access denied / sharing / lock violation
_DELAYS = (0.05, 0.1, 0.2, 0.4, 0.8, 1.0, 1.0, 1.0, 1.0, 1.0)


def replace_with_retry(src, dst, *, replace=None, sleep=None):
    """Repeat the same atomic replacement; permanent errors still propagate."""
    replace = os.replace if replace is None else replace
    sleep = time.sleep if sleep is None else sleep
    for delay in (*_DELAYS, None):
        try:
            return replace(src, dst)
        except PermissionError as exc:
            if getattr(exc, 'winerror', None) not in _RETRYABLE or delay is None:
                raise
            sleep(delay)


class _OSProxy:
    def __getattr__(self, name):
        return getattr(os, name)

    def replace(self, src, dst):
        return replace_with_retry(src, dst)


@contextmanager
def windows_atomic_replacement(*, enabled=None):
    """Scope the adapter to the ITKD market command, not the global os module."""
    if enabled is None:
        enabled = os.name == 'nt'
    if not enabled:
        yield
        return
    from itkd_shadow.management.commands import itkd_shadow_market
    with patch.object(itkd_shadow_market, 'os', _OSProxy()):
        yield
