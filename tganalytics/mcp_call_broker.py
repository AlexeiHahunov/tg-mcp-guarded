"""Outbound audio signalling in the existing ACTIONS session only.

Protocol 1 adapted from GoSync DeedKit c9dac475, see LICENSE.deedkit.
No login, message RPCs, incoming calls, media runtime or client construction.
"""

import asyncio
import base64
import contextlib
import hmac
import json
import os
import re
import stat
from pathlib import Path

from telethon import events, functions as rpc, types as tl
from telethon.extensions import BinaryReader
from tganalytics.infra.limiter import get_rate_limiter
from tganalytics.infra.voice_ipc import private_dir, private_fd, process_lock
from tganalytics.infra.voice_telegram import (
    input_peer,
    owner_client,
    require_voice_session,
    voice_safe_call,
)


class BrokerError(Exception):
    pass


def pack(value):
    if isinstance(value, bool):
        return {"bool": value}
    return {"tl": base64.b64encode(bytes(value)).decode("ascii")}


def unpack(value):
    if "bool" in value:
        return bool(value["bool"])
    raw = base64.b64decode(value["tl"], validate=True)
    if len(raw) > 48000:
        raise BrokerError("payload_too_large")
    with BinaryReader(raw) as reader:
        result = reader.tgread_object()
        if reader.read():
            raise BrokerError("trailing_payload")
        return result


def read_token(path):
    if not path.is_absolute():
        raise ValueError("absolute broker token path required")
    with os.fdopen(private_fd(path, os.O_RDONLY), "rb") as stream:
        token = stream.read(257).strip()
    if not re.fullmatch(rb"[A-Za-z0-9_-]{32,128}", token):
        raise ValueError("invalid broker token")
    return token


class SessionBroker:
    def __init__(self, ctx, socket, token, account, check_target):
        self.ctx, self.socket, self.token = ctx, socket, token
        self.account, self.check_target = account, check_target
        self.server = self.current = None
        self.handlers = set()
        self.event = events.Raw(
            types=(tl.UpdatePhoneCall, tl.UpdatePhoneCallSignalingData)
        )

    async def start(self):
        private_dir(self.socket.parent)
        # Caller holds the directory's process lock. Never unlink a file or symlink.
        try:
            info = self.socket.lstat()
        except FileNotFoundError:
            pass
        else:
            if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid():
                raise ValueError("unsafe call socket")
            self.socket.unlink()
        self.server = await asyncio.start_unix_server(
            self._accept, path=self.socket, limit=65536, start_serving=False
        )
        os.chmod(self.socket, 0o600)
        await self.server.start_serving()

    async def close(self):
        if self.server:
            self.server.close()
            await self.server.wait_closed()
            self.socket.unlink(missing_ok=True)
        tasks = list(self.handlers)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    @staticmethod
    async def _send(state, value):
        async with state["lock"]:
            state["writer"].write(json.dumps(value).encode() + b"\n")
            await asyncio.wait_for(state["writer"].drain(), 5)

    async def _update(self, update):
        state = self.current
        if not state or not state.get("requested") or state.get("discarded"):
            return
        peer = state.get("call")
        if isinstance(update, tl.UpdatePhoneCall):
            call = update.phone_call
            if isinstance(call, tl.PhoneCallRequested) or getattr(call, "video", False):
                return
            if peer is None:
                # A reply can race requestCall. Wait for its authoritative id before
                # dispatch; never bind to another call made by the same account.
                if (
                    getattr(call, "admin_id", None) == self.account
                    and getattr(call, "participant_id", None) == state["user"]
                    and len(state["early"]) < 8
                ):
                    state["early"].append(update)
                return
            if call.id != peer.id:
                return
        elif isinstance(update, tl.UpdatePhoneCallSignalingData):
            if not peer or update.phone_call_id != peer.id:
                return
        else:
            return
        with contextlib.suppress(ConnectionError, RuntimeError, TimeoutError):
            await self._send(state, {"update": pack(update)})

    async def _peer(self, state, who):
        if type(who) is not int or who not in {state["user"], self.account}:
            raise BrokerError("peer_not_allowed")
        if who == self.account:
            return tl.InputPeerUser(who, state["me"].access_hash or 0)
        if "peer" not in state:
            peer = await input_peer(state["client"], who, self.account)
            if not isinstance(peer, tl.InputPeerUser) or peer.user_id != who:
                raise BrokerError("private_user_required")
            state["peer"] = peer
        return state["peer"]

    async def _operation(self, state, msg):
        operation = msg.get("operation")
        if operation == "get_me":
            return {"user_id": self.account}
        if operation == "get_peer":
            return pack(await self._peer(state, msg.get("user")))
        if operation != "rpc" or state.get("discarded"):
            raise BrokerError("operation_not_allowed")
        req = unpack(msg["payload"])
        if isinstance(req, rpc.messages.GetDhConfigRequest):
            if req.random_length != 256 or req.version != 0:
                raise BrokerError("invalid_dh_request")
        elif isinstance(req, rpc.phone.RequestCallRequest):
            if (
                state.get("requested")
                or req.video
                or len(req.g_a_hash) != 32
                or not isinstance(req.protocol, tl.PhoneCallProtocol)
                or not isinstance(req.user_id, (tl.InputUser, tl.InputPeerUser))
                or req.user_id.user_id != state["user"]
            ):
                raise BrokerError("dial_not_allowed")
            peer = await self._peer(state, state["user"])
            if req.user_id.access_hash != peer.access_hash:
                raise BrokerError("dial_not_allowed")
            req.user_id = tl.InputUser(peer.user_id, peer.access_hash)
            state["requested"] = True
        elif isinstance(
            req,
            (
                rpc.phone.ConfirmCallRequest,
                rpc.phone.SendSignalingDataRequest,
                rpc.phone.DiscardCallRequest,
            ),
        ):
            peer = state.get("call")
            if (
                not peer
                or not isinstance(req.peer, tl.InputPhoneCall)
                or req.peer != peer
            ):
                raise BrokerError("call_not_allowed")
            if (
                isinstance(req, rpc.phone.SendSignalingDataRequest)
                and len(req.data) > 32000
            ):
                raise BrokerError("signaling_too_large")
            if isinstance(req, rpc.phone.ConfirmCallRequest) and not isinstance(
                req.protocol, tl.PhoneCallProtocol
            ):
                raise BrokerError("protocol_not_allowed")
            if isinstance(req, rpc.phone.DiscardCallRequest):
                if req.video or not isinstance(
                    req.reason,
                    (tl.PhoneCallDiscardReasonHangup, tl.PhoneCallDiscardReasonMissed),
                ):
                    raise BrokerError("discard_not_allowed")
                state["discarded"] = True
        else:
            raise BrokerError("rpc_not_allowed")
        result = await voice_safe_call(state["client"], req)
        if isinstance(req, rpc.phone.RequestCallRequest):
            call = result.phone_call
            if call.admin_id != self.account or call.participant_id != state["user"]:
                raise BrokerError("call_not_allowed")
            state["call"] = tl.InputPhoneCall(call.id, call.access_hash)
        # The audio shim only consumes phone_call. Never forward a contact list
        # or unrelated updates piggybacked on discard.
        if isinstance(result, tl.phone.PhoneCall):
            result = tl.phone.PhoneCall(result.phone_call, [])
        if isinstance(req, rpc.phone.DiscardCallRequest):
            return pack(True)
        return pack(result)

    async def _accept(self, reader, writer):
        task = asyncio.current_task()
        self.handlers.add(task)
        state = {"writer": writer, "lock": asyncio.Lock(), "early": []}
        try:
            hello = json.loads(await asyncio.wait_for(reader.readline(), 5))
            token = hello.get("token")
            if not isinstance(token, str) or not hmac.compare_digest(
                token.encode(), self.token
            ):
                raise BrokerError("authentication_required")
            ready = {"ready": True, "account_id": self.account, "protocol": 1}
            cooldown = (await asyncio.to_thread(get_rate_limiter().get_circuit_state))[
                "remaining_seconds"
            ]
            user = hello.get("user")
            allowed = (
                type(user) is int
                and 0 < user < 10**18
                and user != self.account
                and bool(self.check_target(str(user))[0])
            )
            if hello.get("probe") is True:
                # Apply the same local policy without opening a session or making an RPC.
                if "user" in hello:
                    ready["recipient_allowed"] = allowed
                await self._send(state, {**ready, "cooldown_secs": cooldown})
                return
            if not allowed:
                raise BrokerError("recipient_not_allowed")
            if cooldown:
                raise BrokerError("telegram_rate_limited")
            if self.current:
                raise BrokerError("another_call_active")
            self.current = state
            client, me = await asyncio.wait_for(
                owner_client(self.ctx, self.account), 25
            )
            state.update(client=client, me=me, user=user)
            client.add_event_handler(self._update, self.event)
            await self._send(state, ready)
            while raw := await asyncio.wait_for(reader.readline(), 660):
                msg = json.loads(raw)
                identity = msg.get("id")
                if not isinstance(identity, str) or not 0 < len(identity) <= 100:
                    raise BrokerError("invalid_request")
                try:
                    result = await asyncio.wait_for(self._operation(state, msg), 30)
                    response = {"id": identity, "result": result}
                except BrokerError as exc:
                    response = {"id": identity, "error": str(exc)}
                except Exception:
                    response = {"id": identity, "error": "provider_rpc_unavailable"}
                await self._send(state, response)
                if state.get("call"):
                    for update in state["early"]:
                        await self._update(update)
                    state["early"].clear()
        except Exception as exc:
            with contextlib.suppress(Exception):
                await self._send(
                    state,
                    {
                        "error": (
                            str(exc)
                            if isinstance(exc, BrokerError)
                            else "broker_unavailable"
                        )
                    },
                )
        finally:
            if "client" in state:
                state["client"].remove_event_handler(self._update, self.event)
                if state.get("call") and not state.get("discarded"):
                    req = rpc.phone.DiscardCallRequest(
                        state["call"],
                        0,
                        tl.PhoneCallDiscardReasonHangup(),
                        0,
                        video=False,
                    )
                    with contextlib.suppress(Exception, asyncio.CancelledError):
                        await asyncio.wait_for(
                            voice_safe_call(state["client"], req), 10
                        )
            if self.current is state:
                self.current = None
            self.handlers.discard(task)
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()


@contextlib.asynccontextmanager
async def call_broker_from_env(ctx, *, actions_enabled, unsafe_override, check_target):
    if (
        not actions_enabled
        or unsafe_override
        or os.environ.get("TG_ACTION_PROCESS") != "1"
        or os.environ.get("TG_WRITE_CONTEXT") != "actions_mcp"
        or os.environ.get("TG_CALL_BROKER_ENABLED") != "1"
    ):
        raise ValueError("call broker requires guarded ACTIONS")
    require_voice_session("actions")
    account = int(os.environ["TG_EVENT_ACCOUNT_ID"])
    if account <= 0 or ctx.allow_session_switch or not ctx.require_existing_auth:
        raise ValueError("fixed owner account required")
    path = Path(os.environ["TG_CALL_BROKER_SOCKET"]).expanduser()
    if path.name != "broker.sock":
        raise ValueError("dedicated broker.sock required")
    token = read_token(Path(os.environ["TG_CALL_BROKER_TOKEN_FILE"]).expanduser())
    with process_lock(private_dir(path.parent) / "broker.lock"):
        broker = SessionBroker(ctx, path, token, account, check_target)
        try:
            await broker.start()
            yield
        finally:
            await broker.close()
