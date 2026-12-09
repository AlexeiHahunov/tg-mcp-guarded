from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telethon.tl.types import Channel, Message, PeerChannel

import mcp_server_actions as actions
from tganalytics.domain.groups import GroupManager
from tganalytics.infra.reply_budget import LocalQuotaExceeded


@pytest.fixture
def actor(tmp_path, monkeypatch):
    settings = {
        "SAFE_STARTUP_BLOCK_REASON": None, "ACTIONS_ENABLED": True,
        "REQUIRE_ALLOWLIST": True, "ALLOWED_TARGETS": {"-1001000000002"},
        "REQUIRE_CONFIRMATION_TEXT": True, "CONFIRMATION_PHRASE": "confirm-test-reply",
        "REQUIRE_APPROVAL_CODE": True, "IDEMPOTENCY_ENABLED": True,
        "APPROVAL_MIN_AGE_SEC": 0, "APPROVAL_FILE": tmp_path / "approvals.json",
        "IDEMPOTENCY_FILE": tmp_path / "idempotency.json",
    }
    for key, value in settings.items():
        monkeypatch.setattr(actions, key, value)
    peer = Channel(
        id=1000000002, title="Fixture", photo=None, date=datetime.now(timezone.utc),
    )
    sent = Message(id=92, peer_id=PeerChannel(peer.id), date=peer.date, out=True)
    client = SimpleNamespace(
        send_message=AsyncMock(return_value=sent), send_file=AsyncMock(return_value=sent),
    )
    manager = GroupManager(client)
    monkeypatch.setattr(manager, "_resolve_target_entity", AsyncMock(return_value=peer))
    monkeypatch.setattr(actions, "ctx", SimpleNamespace(get_manager=AsyncMock(return_value=manager)))
    return client, peer, manager


@pytest.mark.asyncio
@pytest.mark.parametrize("file", [False, True])
async def test_reply_id_is_approved_forwarded_and_receipted(actor, tmp_path, file):
    client, peer, _ = actor
    target = "-1001000000002"
    args = {"group": target}
    if file:
        source = tmp_path / "fixture.pdf"
        source.write_bytes(b"synthetic bytes")
        args.update(file_path=str(source), caption="text", force_document=True)
        send, rpc = actions.tg_send_file, client.send_file
    else:
        args.update(message_text="text")
        send, rpc = actions.tg_send_message, client.send_message

    legacy = await send(**args, dry_run=True)
    assert (await send(**args, reply_to_message_id=0, dry_run=True))["action_hash"] == legacy["action_hash"]
    preview = await send(**args, reply_to_message_id=29, dry_run=True)
    assert preview["reply_to_message_id"] == 29
    assert preview["action_hash"] != legacy["action_hash"]
    confirm = dict(confirm=True, confirmation_text="confirm-test-reply", approval_code=preview["approval_code"])
    wrong_parent = await send(**args, reply_to_message_id=30, **confirm)
    assert not wrong_parent["success"]
    rpc.assert_not_awaited()

    result = await send(**args, reply_to_message_id=29, **confirm)
    assert result["success"] and result["message_id"] == 92
    assert result["action_hash"] == preview["action_hash"]
    if file:
        rpc.assert_awaited_once_with(peer, str(source), caption="text", reply_to=29, force_document=True)
    else:
        rpc.assert_awaited_once_with(peer, "text", reply_to=29)
    assert not (await send(**args, reply_to_message_id=29, **confirm))["success"]


@pytest.mark.asyncio
async def test_invalid_reply_id_is_rejected_before_provider(actor):
    client, _, _ = actor
    for value in (True, -1, "29"):
        result = await actions.tg_send_message(
            group="-1001000000002", message_text="text", reply_to_message_id=value, dry_run=True,
        )
        assert not result["success"]
    client.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_file_quota_reports_definite_no_send(actor, tmp_path, monkeypatch):
    client, _, manager = actor
    import tganalytics.domain.groups as groups

    monkeypatch.setattr(groups, "_safe_api_call", AsyncMock(side_effect=LocalQuotaExceeded("fixture")))
    source = tmp_path / "fixture.pdf"
    source.write_bytes(b"fixture")
    args = dict(group="-1001000000002", file_path=str(source))
    preview = await actions.tg_send_file(**args, dry_run=True)
    result = await actions.tg_send_file(
        **args, confirm=True, confirmation_text="confirm-test-reply", approval_code=preview["approval_code"],
    )
    assert result["sent"] is False and result["error_code"] == "local_quota_exceeded"
    assert await manager.send_file(args["group"], args["file_path"]) is False
    client.send_file.assert_not_awaited()


@pytest.mark.asyncio
async def test_ambiguous_receipt_cannot_cause_an_automatic_resend(actor):
    client, _, manager = actor
    client.send_message.return_value = None
    args = dict(group="-1001000000002", message_text="text", reply_to_message_id=29)
    preview = await actions.tg_send_message(**args, dry_run=True)
    result = await actions.tg_send_message(
        **args, confirm=True, confirmation_text="confirm-test-reply", approval_code=preview["approval_code"],
    )
    assert not result["success"] and result["error_code"] == "delivery_receipt_unavailable"
    fresh = await actions.tg_send_message(**args, dry_run=True)
    retry = await actions.tg_send_message(
        **args, confirm=True, confirmation_text="confirm-test-reply", approval_code=fresh["approval_code"],
    )
    assert retry["duplicate_blocked"]
    client.send_message.assert_awaited_once()
    # Existing domain callers still receive a bool after an accepted RPC.
    assert await manager.send_message("-1001000000002", "legacy domain caller") is True
