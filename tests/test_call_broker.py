"""Private signalling on fake clients only. No account or media dependency."""

import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telethon import functions as rpc, types as tl

import mcp_call_broker as broker
from tganalytics.infra.voice_telegram import require_voice_session


def test_session_and_credential_guard(tmp_path, monkeypatch):
    session = tmp_path / "owner_actions.session"
    session.touch()
    for name, value in {
        "TG_SESSION_PATH": str(session),
        "TG_SESSION_RUNTIME_MODE": "direct",
        "TG_SESSION_LOCK_MODE": "exclusive",
        "TG_RECEIVE_UPDATES": "0",
        "TG_CALL_BROKER_ENABLED": "0",
    }.items():
        monkeypatch.setenv(name, value)
    assert require_voice_session("actions") == session
    monkeypatch.setenv("TG_RECEIVE_UPDATES", "1")
    with pytest.raises(ValueError):
        require_voice_session("actions")
    monkeypatch.setenv("TG_CALL_BROKER_ENABLED", "1")
    assert require_voice_session("actions") == session
    with pytest.raises(ValueError):
        require_voice_session("read")
    monkeypatch.setenv("TG_RECEIVE_UPDATES", "0")
    with pytest.raises(ValueError):
        require_voice_session("actions")
    secret = tmp_path / "broker.token"
    secret.write_bytes(b"x" * 43)
    secret.chmod(0o644)
    with pytest.raises(ValueError):
        broker.read_token(secret)
    secret.chmod(0o600)
    assert broker.read_token(secret) == b"x" * 43
    link = tmp_path / "link"
    link.symlink_to(secret)
    with pytest.raises(OSError):
        broker.read_token(link)
    assert "pytgcalls" not in sys.modules and "ntgcalls" not in sys.modules


@pytest.fixture
def root():
    with tempfile.TemporaryDirectory(dir="/tmp") as name:
        yield Path(name)


PROTOCOL = tl.PhoneCallProtocol(65, 92, ["fixture"])


class Fake:
    def __init__(self):
        self.handlers = []
        self.requests = []
        self.cooldown = 0

    def add_event_handler(self, fn, event):
        assert event.types == (tl.UpdatePhoneCall, tl.UpdatePhoneCallSignalingData)
        self.handlers.append(fn)

    def remove_event_handler(self, fn, event):
        self.handlers.remove(fn)

    def get_circuit_state(self):
        return {"remaining_seconds": self.cooldown}

    async def safe(self, client, req):
        assert client is self
        self.requests.append(req)
        if isinstance(req, rpc.phone.RequestCallRequest):
            return tl.phone.PhoneCall(
                tl.PhoneCallWaiting(11, 12, 0, 1, 2, PROTOCOL), []
            )
        return True

    def install(self, monkeypatch):
        monkeypatch.setattr(broker, "get_rate_limiter", lambda: self)
        monkeypatch.setattr(
            broker,
            "owner_client",
            AsyncMock(return_value=(self, tl.User(1, access_hash=5))),
        )
        monkeypatch.setattr(
            broker, "input_peer", AsyncMock(return_value=tl.InputPeerUser(2, 6))
        )
        monkeypatch.setattr(broker, "voice_safe_call", self.safe)


async def open_client(path, **args):
    reader, writer = await asyncio.open_unix_connection(str(path))
    writer.write(json.dumps({"user": 2, "token": "x" * 43, **args}).encode() + b"\n")
    return reader, writer, json.loads(await asyncio.wait_for(reader.readline(), 2))


@pytest.mark.asyncio
async def test_guarded_lifespan_and_updates(monkeypatch, root):
    fake = Fake()
    fake.install(monkeypatch)
    secret, sock = root / "tg-broker.token", root / "broker.sock"
    secret.write_bytes(b"x" * 43)
    secret.chmod(0o600)
    session = root / "owner_actions.session"
    session.touch()
    for name, value in {
        "TG_WRITE_CONTEXT": "actions_mcp",
        "TG_ACTION_PROCESS": "1",
        "TG_SESSION_PATH": str(session),
        "TG_SESSION_RUNTIME_MODE": "direct",
        "TG_SESSION_LOCK_MODE": "exclusive",
        "TG_RECEIVE_UPDATES": "1",
        "TG_EVENT_ACCOUNT_ID": "1",
        "TG_CALL_BROKER_ENABLED": "1",
        "TG_CALL_BROKER_SOCKET": str(sock),
        "TG_CALL_BROKER_TOKEN_FILE": str(secret),
    }.items():
        monkeypatch.setenv(name, value)
    ctx = SimpleNamespace(allow_session_switch=False, require_existing_auth=True)
    opts = dict(actions_enabled=True, check_target=lambda value: (value == "2", None))
    with pytest.raises(ValueError):
        async with broker.call_broker_from_env(ctx, **opts, unsafe_override=True):
            pytest.fail()
    async with broker.call_broker_from_env(ctx, **opts, unsafe_override=False):
        assert sock.stat().st_mode & 0o777 == 0o600
        for kwargs, error in [
            (dict(token="bad"), "authentication_required"),
            (dict(user=3), "recipient_not_allowed"),
        ]:
            _, w, reply = await open_client(sock, **kwargs)
            w.close()
            assert reply["error"] == error
        for target, expected in [(2, True), (3, False), (1, False), (True, False)]:
            _, w, probe = await open_client(sock, probe=True, user=target)
            w.close()
            assert probe["recipient_allowed"] is expected
        broker.owner_client.assert_not_called()
        fake.cooldown = 8
        _, w, probe = await open_client(sock, probe=True)
        w.close()
        assert probe["ready"] and probe["cooldown_secs"] == 8
        _, w, limited = await open_client(sock)
        w.close()
        assert limited["error"] == "telegram_rate_limited"
        broker.owner_client.assert_not_called()
        fake.cooldown = 0
        reader, writer, hello = await open_client(sock)
        assert hello["ready"] and hello["account_id"] == 1
        _, w, second = await open_client(sock)
        w.close()
        assert second["error"] == "another_call_active"

        async def send(req):
            writer.write(
                json.dumps(
                    {"id": "1", "operation": "rpc", "payload": broker.pack(req)}
                ).encode()
                + b"\n"
            )
            return json.loads(await asyncio.wait_for(reader.readline(), 2))

        assert (
            await send(
                rpc.messages.SendMessageRequest(tl.InputPeerUser(2, 6), "forbidden")
            )
        )["error"] == "rpc_not_allowed"
        for peer, video in [
            (tl.InputUser(2, 6), True),
            (tl.InputUser(2, 7), False),
            (tl.InputUser(3, 6), False),
        ]:
            req = rpc.phone.RequestCallRequest(
                peer, b"a" * 32, PROTOCOL, video=video, random_id=20
            )
            assert (await send(req))["error"] == "dial_not_allowed"
        assert not fake.requests
        req = rpc.phone.RequestCallRequest(
            tl.InputPeerUser(2, 6), b"a" * 32, PROTOCOL, random_id=30
        )
        assert broker.unpack((await send(req))["result"]).phone_call.id == 11
        assert (await send(req))["error"] == "dial_not_allowed"
        assert (
            await send(
                rpc.phone.SendSignalingDataRequest(tl.InputPhoneCall(13, 12), b"x")
            )
        )["error"] == "call_not_allowed"
        update = fake.handlers[0]
        await update(
            tl.UpdatePhoneCall(
                tl.PhoneCallRequested(11, 12, 0, 2, 1, b"a" * 32, PROTOCOL)
            )
        )
        await update(tl.UpdatePhoneCall(tl.PhoneCallDiscarded(99)))
        await update(tl.UpdatePhoneCallSignalingData(99, b"other"))
        await update(tl.UpdatePhoneCallSignalingData(11, b"ours"))
        assert (
            broker.unpack(json.loads(await reader.readline())["update"]).data == b"ours"
        )
        await update(
            tl.UpdatePhoneCall(
                tl.PhoneCallAccepted(11, 12, 0, 1, 2, b"b" * 256, PROTOCOL)
            )
        )
        assert (
            broker.unpack(json.loads(await reader.readline())["update"]).phone_call.id
            == 11
        )
        writer.close()
        await writer.wait_closed()
        for _ in range(50):
            if not fake.handlers:
                break
            await asyncio.sleep(0.01)
    assert not sock.exists() and not fake.handlers
    assert [type(r) for r in fake.requests] == [
        rpc.phone.RequestCallRequest,
        rpc.phone.DiscardCallRequest,
    ]


@pytest.mark.asyncio
async def test_two_telethon_versions_and_native_shim(root, monkeypatch):
    """Supply DEEDKIT_CALLS_DIR with its locked .venv to run both ends."""
    if not os.environ.get("DEEDKIT_CALLS_DIR"):
        pytest.skip("integration requires the Python 3.13 calls checkout")
    import telethon

    assert sys.version_info[:2] == (3, 12) and telethon.__version__ == "1.46.0"
    calls = Path(os.environ["DEEDKIT_CALLS_DIR"])
    fake = Fake()
    fake.install(monkeypatch)
    sock = root / "broker.sock"
    server = broker.SessionBroker(
        None, sock, b"x" * 43, 1, lambda value: (value == "2", None)
    )
    await server.start()
    try:
        peer = tl.InputPhoneCall(11, 12)
        items = [
            rpc.messages.GetDhConfigRequest(0, 256),
            rpc.phone.RequestCallRequest(
                tl.InputUser(2, 6), b"a" * 32, PROTOCOL, random_id=4
            ),
            rpc.phone.ConfirmCallRequest(peer, b"b" * 256, 5, PROTOCOL),
            rpc.phone.SendSignalingDataRequest(peer, b"fixture"),
            rpc.phone.DiscardCallRequest(peer, 0, tl.PhoneCallDiscardReasonHangup(), 0),
            tl.InputPeerUser(2, 6),
            tl.InputUser(2, 6),
            peer,
            tl.UpdatePhoneCall(tl.PhoneCallWaiting(11, 12, 0, 1, 2, PROTOCOL)),
            tl.UpdatePhoneCallSignalingData(11, b"fixture"),
        ]
        process = await asyncio.create_subprocess_exec(
            str(calls / ".venv/bin/python"),
            "-c",
            CROSS,
            str(sock),
            cwd=calls,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
        )
        try:
            out, _ = await asyncio.wait_for(
                process.communicate(
                    json.dumps([broker.pack(v) for v in items]).encode()
                ),
                45,
            )
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert process.returncode == 0
        assert [bytes(broker.unpack(v)) for v in json.loads(out.splitlines()[-1])] == [
            bytes(v) for v in items
        ]
        assert [type(r) for r in fake.requests] == [type(r) for r in items[:5]]
        assert "ntgcalls" not in sys.modules and "pytgcalls" not in sys.modules
    finally:
        await server.close()


CROSS = """
import asyncio, json, sys, telethon
from telegram_broker import BrokerClient, pack, unpack
from pytgcalls import PyTgCalls
from pytgcalls.pytgcalls_session import PyTgCallsSession
from telegram_audio import dispose_native, TelegramCalls, ServiceError
from pathlib import Path
assert sys.version_info[:2] == (3,13) and telethon.__version__ == "1.45.0"
items = [unpack(v) for v in json.load(sys.stdin)]
async def run():
    PyTgCallsSession.notice_displayed=True
    path=Path(sys.argv[1]).with_name("probe.token")
    path.write_bytes(b"x"*43)
    path.chmod(0o600)
    provider=TelegramCalls({"socket":sys.argv[1],"token_file":path},None,None,None)
    assert (await provider.probe())["connected"]
    assert (await provider.preflight({"destination":"2"}))["recipient_allowed"]
    try:
        await provider.preflight({"destination":"3"})
    except ServiceError as exc:
        assert exc.code == "recipient_not_allowed"
    else:
        raise AssertionError("unapproved Telegram recipient passed preflight")
    client=BrokerClient(sys.argv[1],"x"*43,2)
    await client.connect()
    native=PyTgCalls(client,workers=2)
    try:
        await native.start()
        assert native._my_id == 1 and native._cache_local_peer.user_id == 1
        assert (await client.get_input_entity(2)).user_id == 2
        for req in items[:5]:
            await client._call(None,req)
    finally:
        await client.close()
        dispose_native(native)
asyncio.run(run())
print(json.dumps([pack(v) for v in items]))
"""


@pytest.mark.asyncio
async def test_real_actions_lifespan_owns_both_private_sockets(monkeypatch, root):
    import mcp_server_actions as actions

    fake = Fake()
    fake.install(monkeypatch)
    token, socket, voice = (
        root / "test.token",
        root / "broker.sock",
        root / "voice.sock",
    )
    token.write_bytes(b"x" * 43)
    token.chmod(0o600)
    session = root / "owner_actions.session"
    session.touch()
    for name, value in {
        "TG_WRITE_CONTEXT": "actions_mcp",
        "TG_ACTION_PROCESS": "1",
        "TG_SESSION_PATH": str(session),
        "TG_SESSION_RUNTIME_MODE": "direct",
        "TG_SESSION_LOCK_MODE": "exclusive",
        "TG_RECEIVE_UPDATES": "1",
        "TG_EVENT_ACCOUNT_ID": "1",
        "TG_CALL_BROKER_ENABLED": "1",
        "TG_CALL_BROKER_SOCKET": str(socket),
        "TG_CALL_BROKER_TOKEN_FILE": str(token),
        "TG_VOICE_DELIVERY_MODE": "policy",
        "TG_VOICE_ACTIVATION_EPOCH": "1",
        "TG_VOICE_DELIVERY_SOCKET": str(voice),
    }.items():
        monkeypatch.setenv(name, value)
    for name in ("VOICE_DELIVERY_ENABLED", "CALL_BROKER_ENABLED", "ACTIONS_ENABLED"):
        monkeypatch.setattr(actions, name, True)
    monkeypatch.setattr(actions, "UNSAFE_OVERRIDE", False)
    monkeypatch.setattr(
        actions,
        "ctx",
        SimpleNamespace(allow_session_switch=False, require_existing_auth=True),
    )
    app = actions.ActionsMCP("fixture").streamable_http_app()
    async with app.router.lifespan_context(app):
        assert socket.is_socket() and voice.is_socket()
        _, writer, status = await open_client(socket, probe=True)
        writer.close()
        await writer.wait_closed()
        assert status["ready"]
        broker.owner_client.assert_not_called()
    assert not socket.exists() and not voice.exists()
    assert list(root.glob("*.session")) == [session]
