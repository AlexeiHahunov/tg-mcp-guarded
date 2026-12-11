"""Hermetic MCP reads: no Telegram session, credentials, or transport."""
import json
from datetime import datetime, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock

import pytest
from mcp.server.fastmcp import FastMCP
from telethon.tl.types import (
    Message, MessageReactions, PeerUser, ReactionCount, ReactionCustomEmoji, ReactionEmoji,
)

from mcp_read_reactions import register_reaction_reads
from tganalytics.domain.groups import GroupManager


@pytest.mark.asyncio
async def test_history_and_exact_mcp_reads_share_the_loaded_reaction_snapshot(monkeypatch):
    import mcp_server_read as read

    peer = PeerUser(42)
    message = Message(
        id=1128, peer_id=peer, from_id=peer, date=datetime(2026, 12, 11, tzinfo=timezone.utc),
        message="fixture",
    )

    async def history(*_args, **_kwargs):
        yield message

    client = SimpleNamespace(
        iter_messages=Mock(side_effect=history), get_messages=AsyncMock(return_value=message),
    )
    manager = GroupManager(client)
    monkeypatch.setattr(manager, "_resolve_read_entity", AsyncMock(return_value=peer))
    monkeypatch.setattr(read.ctx, "get_manager", AsyncMock(return_value=manager))

    async def records():
        history = await read.tg_get_messages("42", limit=1)
        since = await read.tg_get_messages_since("42", cutoff_iso="2026-12-10", limit=1)
        detail = await read.tg_get_full_message("42", message_id=1128)
        assert detail["success"]
        return [history["messages"][0], since["messages"][0], detail]

    summary = [
        {"kind": "emoji", "emoji": "❤‍🔥", "count": 2, "chosen": True},
        {"kind": "emoji", "emoji": "👍", "count": 1, "chosen": False},
        {"kind": "custom_emoji", "custom_emoji_id": 101, "count": 1, "chosen": True},
    ]
    message.reactions = MessageReactions(results=[
        ReactionCount(ReactionEmoji("❤‍🔥"), 2, chosen_order=0),
        ReactionCount(ReactionEmoji("👍"), 1),
        ReactionCount(ReactionCustomEmoji(101), 1, chosen_order=1),
    ])
    for record in await records():
        assert record["own_reactions"] == ["❤‍🔥"]
        assert record["own_custom_emoji_ids"] == [101]
        assert record["reactions_summary"] == summary
        assert record["reactions_complete"] is True
    assert client.iter_messages.call_count == 2
    client.get_messages.assert_awaited_once_with(peer, ids=1128)

    message.reactions.min = True
    for record in await records():
        assert record["own_reactions"] is None
        assert record["own_custom_emoji_ids"] is None
        assert record["reactions_complete"] is False
        assert record["reactions_summary"] == [entry | {"chosen": None} for entry in summary]

    message.reactions = MessageReactions(results=[ReactionCount(ReactionEmoji("❤‍🔥"), 1)])
    for record in await records():
        assert record["own_reactions"] == []
        assert record["reactions_complete"] is True

    message.reactions = None
    for record in await records():
        assert record["own_reactions"] == record["own_custom_emoji_ids"] == []
        assert record["reactions_summary"] == []
        assert record["reactions_complete"] is True


class OwnReactions(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.message = SimpleNamespace(id=1128, text="must not be returned", reactions=None)
        self.client = SimpleNamespace(get_messages=AsyncMock(return_value=self.message))
        self.manager = SimpleNamespace(_resolve_read_entity=AsyncMock(return_value="exact-entity"))
        self.ctx = SimpleNamespace(client=self.client, get_manager=AsyncMock(return_value=self.manager))
        self.calls = []

        async def safe_call(function, *args, **kwargs):
            self.calls.append(kwargs.pop("operation_type"))
            return await function(*args, **kwargs)

        self.server = FastMCP("fixture")
        register_reaction_reads(self.server, self.ctx, safe_call)

    async def call(self, **args):
        result = await self.server.call_tool("tg_get_message_reactions", args)
        # The installed MCP release returns content blocks; newer releases may
        # additionally return structured content. Exercise the installed ABI.
        if isinstance(result, tuple):
            return result[1]
        return json.loads(result[0].text)

    async def test_only_own_standard_and_custom_without_body(self):
        self.message.reactions = SimpleNamespace(results=[
            SimpleNamespace(chosen_order=0, reaction=ReactionEmoji("👾")),
            SimpleNamespace(chosen_order=None, reaction=ReactionEmoji("👍")),
            SimpleNamespace(chosen_order=1, reaction=ReactionCustomEmoji(42)),
        ])
        result = await self.call(group="-100123", message_id=1128)
        self.assertEqual(result, {"message_id": 1128, "own_reactions": ["👾"],
                                  "own_custom_emoji_ids": [42], "observed": True})
        self.assertEqual(self.calls, ["api"])
        self.manager._resolve_read_entity.assert_awaited_once_with("-100123", allow_users=True)
        self.client.get_messages.assert_awaited_once_with("exact-entity", ids=1128)

    async def test_no_reaction_is_observed_not_historical_failure(self):
        result = await self.call(group="-100123", message_id=1128)
        self.assertEqual(result["own_reactions"], [])
        self.assertTrue(result["observed"])

    async def test_minimized_state_is_not_an_authoritative_absence(self):
        self.message.reactions = SimpleNamespace(min=True, results=[])
        with self.assertRaisesRegex(Exception, "reaction_state_minimized"):
            await self.call(group="-100123", message_id=1128)

    async def test_missing_or_mismatched_message_is_error(self):
        for message in (None, SimpleNamespace(id=999)):
            self.client.get_messages.return_value = message
            with self.assertRaisesRegex(Exception, "reaction_message_unavailable"):
                await self.call(group="-100123", message_id=1128)

    async def test_unresolved_target_never_falls_back_to_unscoped_read(self):
        self.manager._resolve_read_entity.return_value = None
        with self.assertRaisesRegex(Exception, "reaction_target_unavailable"):
            await self.call(group="-100123", message_id=1128)
        self.client.get_messages.assert_not_awaited()

    async def test_strict_ids_fail_before_provider(self):
        for value in (True, "1128", 1128.0, 0, -1):
            with self.assertRaises(Exception):
                await self.call(group="-100123", message_id=value)
        self.ctx.get_manager.assert_not_awaited()

    async def test_provider_failure_remains_unknown(self):
        self.client.get_messages.side_effect = TimeoutError("fixture-read-timeout")
        with self.assertRaisesRegex(Exception, "fixture-read-timeout"):
            await self.call(group="-100123", message_id=1128)

    async def test_unknown_own_reaction_is_not_empty_success(self):
        self.message.reactions = SimpleNamespace(results=[
            SimpleNamespace(chosen_order=0, reaction=object()),
        ])
        with self.assertRaisesRegex(Exception, "reaction_type_unavailable"):
            await self.call(group="-100123", message_id=1128)

    async def test_catalog_has_exact_read_only_schema(self):
        tools = await self.server.list_tools()
        self.assertEqual([t.name for t in tools], ["tg_get_message_reactions"])
        tool = tools[0]
        self.assertTrue(tool.annotations.readOnlyHint)
        self.assertFalse(tool.annotations.destructiveHint)
        self.assertEqual(tool.inputSchema["properties"]["message_id"]["type"], "integer")


if __name__ == "__main__":
    unittest.main()
