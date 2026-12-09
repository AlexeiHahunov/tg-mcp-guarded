"""Local publishing and owner-event routing for Telegram materials."""

import os
from dataclasses import dataclass
from pathlib import Path

READ_URL = "http://127.0.0.1:18792/mcp"
ACTIONS_URL = "http://127.0.0.1:18793/mcp"
DEFAULT_STATE = Path.home() / ".local/state/tg-event-dispatcher"
DEFAULT_SOCKET = Path.home() / ".local/state/tg-mcp-events/events.sock"


class DispatchError(RuntimeError):
    """Fixed diagnostic codes safe to print without provider payloads."""


@dataclass(frozen=True)
class TelegramScope:
    owner_id: int
    channel_id: int

    def __post_init__(self):
        if self.owner_id <= 0 or self.channel_id >= -1_000_000_000_000:
            raise DispatchError("materials_require_owner_and_marked_channel_ids")

    @classmethod
    def from_env(cls):
        try:
            return cls(
                int(os.environ["TG_EVENT_ACCOUNT_ID"]),
                int(os.environ["TG_MATERIALS_CHANNEL_ID"]),
            )
        except (KeyError, ValueError):
            raise DispatchError(
                "materials_require_owner_and_marked_channel_ids"
            ) from None


def diagnostic(error: Exception) -> str:
    if isinstance(error, ExceptionGroup) and len(error.exceptions) == 1:
        return diagnostic(error.exceptions[0])
    return str(error) if isinstance(error, DispatchError) else type(error).__name__
