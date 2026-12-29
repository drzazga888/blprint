"""Deterministic identities of logical objects."""

from __future__ import annotations

from collections.abc import Callable
from uuid import UUID, uuid5

#: ``strategy(request_id, address)`` returns a stable correlation id.
IdentityStrategy = Callable[[str, str], str]

_NAMESPACE = UUID("9a7f7f0e-3a0b-5d0c-9c5e-6b1d0f3c2a41")


def uuid5_identity(request_id: str, address: str) -> str:
    """UUIDv5 of the address, namespaced by the request id.

    A ``request_id`` that is not a UUID is first hashed into one.
    """
    try:
        namespace = UUID(request_id)
    except ValueError:
        namespace = uuid5(_NAMESPACE, request_id)
    return str(uuid5(namespace, address))


__all__ = ["IdentityStrategy", "uuid5_identity"]
