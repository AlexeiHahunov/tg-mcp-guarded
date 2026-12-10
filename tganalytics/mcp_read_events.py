"""Local push stream driven by the guarded Read MCP's existing Telegram client."""

from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import stat
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from pathlib import Path

from telethon import events, types, utils

from mcp_read_reactions import extract_own_reactions, own_reaction_date
from mcp_read_voice import VoiceReader
from tganalytics.infra.event_socket import EventSocket, transport_connected
from tganalytics.infra.event_spool import OWNER_REACTION_EMOJI, EventSpool
from tganalytics.infra.limiter import safe_call
from tganalytics.infra.peer_subscription import PeerSubscriptionError, resolve_peer
from tganalytics.infra.voice_ipc import VoiceScope
from tganalytics.infra.voice_telegram import require_voice_session

logger = logging.getLogger(__name__)
OWNER_REACTION = types.ReactionEmoji(OWNER_REACTION_EMOJI)
CHANNEL_RECONCILE_PAGE = 200
WATCH_HISTORY_LIMIT = 100


class ReadEventHub:
    def __init__(self, ctx, socket_path: Path, account_id: int, watch_chats: set[int],
                 *, voice=None, watch_enabled=False):
        if account_id <= 0 or not watch_chats or any(
            utils.resolve_id(peer)[1] is not types.PeerChannel for peer in watch_chats
        ):
            raise ValueError("a positive account ID and marked channel IDs are required")
        if not socket_path.is_absolute():
            raise ValueError("TG_EVENT_SOCKET must be an absolute path")
        self.ctx = ctx
        self.socket_path = socket_path
        self.account_id = account_id
        self.watch_chats = watch_chats
        self.voice = voice
        self.watch_enabled = watch_enabled
        self._watch_targets = {}
        self._watch_lock = asyncio.Lock()
        self._channel_lock = asyncio.Lock()
        self._reaction_reads = asyncio.Semaphore(4)
        self._targets = {}
        self._startup_checkpoints = {}
        self._client = None
        self._last_reconnect = None
        self._started_at = datetime.now(timezone.utc).replace(microsecond=0)
        self.check_interval = 1.0

    @classmethod
    def from_env(cls, ctx):
        if (os.environ.get("TG_SESSION_RUNTIME_MODE") != "direct"
                or os.environ.get("TG_SESSION_LOCK_MODE") != "exclusive"):
            raise ValueError("embedded events require a direct, exclusively locked read session")
        watch_chats = {
            int(peer) for peer in os.environ.get("TG_EVENT_WATCH_CHATS", "").replace(",", " ").split()
        }
        account_id = int(os.environ.get("TG_EVENT_ACCOUNT_ID", "0"))
        scope = VoiceScope.from_env("TG_VOICE_MODE", account_id)
        voice = None
        if scope.mode != "off":
            require_voice_session("read")
            voice = VoiceReader(scope, Path(os.environ["TG_VOICE_SPOOL_DIR"]).expanduser())
        return cls(
            ctx, Path(os.environ["TG_EVENT_SOCKET"].strip()).expanduser(),
            account_id, watch_chats, voice=voice,
            watch_enabled=os.environ.get("TG_EVENT_DYNAMIC_WATCHES") == "1",
        )

    @asynccontextmanager
    async def run(self):
        import fcntl

        state_dir = self.socket_path.parent
        state_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
        state = state_dir.stat()
        if state.st_uid != os.getuid() or stat.S_IMODE(state.st_mode) != 0o700:
            raise ValueError("event socket requires a dedicated owner-only state directory (0700)")
        lock_fd = os.open(state_dir / "receiver.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        with os.fdopen(lock_fd, "r+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.spool = EventSpool(
                state_dir / "events.sqlite3", self.account_id, self.watch_chats,
                include_owner_outgoing=True, allow_dm_reactions=True,
                allow_unsigned_channel_outgoing=True,
                allow_voice_messages=self.voice is not None,
            )
            self.socket = EventSocket(
                self.spool, self._transport_ready,
                outgoing_sender_id=self.account_id,
                subscribe=self._watch_peer if self.watch_enabled else None,
                unsubscribe=self._unwatch_peer if self.watch_enabled else None,
                watch_history=self._watch_history if self.watch_enabled else None,
            )
            try:
                server = await self.socket.start(self.socket_path)
                supervisor = asyncio.create_task(self._supervise())
                try:
                    yield
                finally:
                    await self.socket.set_ready(False)
                    server.close()
                    supervisor.cancel()
                    with suppress(asyncio.CancelledError):
                        await supervisor
                    if self._client is not None:
                        self._client.remove_event_handler(self._on_reaction)
                        self._client.remove_event_handler(self._on_channel_message)
                        if self.watch_enabled:
                            self._client.remove_event_handler(self._on_watch_message)
                        if self.voice is not None:
                            self._client.remove_event_handler(self._on_voice_message)
                    await self.ctx.release_session()
                    await server.wait_closed()
                    self.socket_path.unlink(missing_ok=True)
            finally:
                self.spool.close()

    def _transport_ready(self) -> bool:
        return transport_connected(self._client) and (
            getattr(self._client._sender, "_reconnect_task", None) is self._last_reconnect
        )

    async def _supervise(self):
        synced = False
        retry_delay = 1.0
        while True:
            try:
                if self._client is not None and not self._transport_ready():
                    await self.socket.set_ready(False)
                await self.ctx.get_manager()
                client = self.ctx.client
                if transport_connected(client):
                    # Also reconcile reconnects that started and ended between local probes.
                    reconnect = getattr(client._sender, "_reconnect_task", None)
                    if not self.socket.ready:
                        await self.socket.set_ready(False)
                        async with self._channel_lock:
                            await self._sync(client, catch_up=synced)
                            self._last_reconnect = reconnect
                            await self.socket.set_ready(True)
                        synced = True
                retry_delay = 1.0
                await asyncio.sleep(self.check_interval)
            except Exception as exc:
                await self.socket.set_ready(False)
                logger.warning("Telegram event stream unavailable (%s)", type(exc).__name__)
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 30)

    async def _sync(self, client, *, catch_up: bool):
        if self._client is None:
            me = await safe_call(client.get_me, operation_type="api")
            if me is None or me.id != self.account_id:
                raise ValueError("event session account mismatch")
            self._client = client
            client.add_event_handler(
                self._on_reaction, events.Raw((types.UpdateMessageReactions, types.UpdateEditMessage)),
            )
            client.add_event_handler(self._on_channel_message, events.NewMessage())
            if self.watch_enabled:
                client.add_event_handler(self._on_watch_message, events.NewMessage())
            if self.voice is not None:
                client.add_event_handler(self._on_voice_message, events.NewMessage())

        for peer in sorted(self.watch_chats):
            await self._reconcile_channel(client, peer)
        if catch_up or self.voice is not None:
            # Catch up voice updates from the activation window after process restarts.
            # Reaction timestamps and channel checkpoints retain their own filters.
            await safe_call(client.catch_up, operation_type="api")

    async def _reconcile_channel(self, client, peer: int):
        target = self._targets.get(peer)
        if target is None:
            try:
                target = await resolve_peer(client, peer, safe_call)
            except PeerSubscriptionError as exc:
                if exc.reason_code != "peer_unresolved":
                    raise
                await safe_call(client.get_dialogs, limit=200, operation_type="api")
                target = await resolve_peer(client, peer, safe_call)
            self._targets[peer] = target

        checkpoint = self.spool.checkpoint(peer)
        if checkpoint is None:
            latest = await safe_call(client.get_messages, target, limit=1, operation_type="api")
            checkpoint = latest[0].id if latest else 0
            self.spool.seed(peer, checkpoint)
            self._startup_checkpoints[peer] = checkpoint
            return

        self._startup_checkpoints.setdefault(peer, checkpoint)
        while True:
            rows = await safe_call(
                client.get_messages, target, min_id=checkpoint, reverse=True,
                limit=CHANNEL_RECONCILE_PAGE, operation_type="api",
            )
            for message in sorted(rows, key=lambda message: message.id):
                if message.id <= checkpoint:
                    raise ValueError("channel history checkpoint did not advance")
                await self._record_channel_message(peer, message)
                checkpoint = message.id
            if len(rows) < CHANNEL_RECONCILE_PAGE:
                return

    async def _watch_target(self, peer):
        if peer not in self._watch_targets:
            # Resolve the exact marked peer using the authenticated READ dialog cache.
            # No username bootstrap or different Telegram client is used for watches.
            self._watch_targets[peer] = await resolve_peer(self._client, peer, safe_call)
        return self._watch_targets[peer]

    async def _watch_peer(self, peer):
        async with self._watch_lock:
            if peer in self.spool.watched_peers():
                return self.spool.watched_peers()[peer]
            target = await self._watch_target(peer)
            latest = await safe_call(self._client.get_messages, target, limit=1, operation_type="api")
            return self.spool.watch_peer(peer, latest[0].id if latest else 0)

    async def _unwatch_peer(self, peer):
        async with self._watch_lock:
            self.spool.unwatch_peer(peer)
            self._watch_targets.pop(peer, None)

    def _watch_message(self, peer, message):
        if (not isinstance(message, types.Message) or utils.get_peer_id(message.peer_id) != peer
                or message.out is True or message.sender_id in (None, 0, self.account_id)):
            return None
        reply = message.reply_to
        parent = None
        if isinstance(reply, types.MessageReplyHeader) and reply.reply_to_peer_id in (None, message.peer_id):
            parent = reply.reply_to_msg_id
        return {
            "kind": "new_message", "chat_id": peer, "message_id": message.id,
            "sender_id": message.sender_id, "outgoing": False,
            "date": message.date.isoformat(), "reply_to_message_id": parent,
            "has_media": message.media is not None,
            "media_type": type(message.media).__name__ if message.media else None,
            "watch_message": True,
        }

    async def _on_watch_message(self, event):
        peer = event.chat_id
        if peer in self.watch_chats or peer not in self.spool.watched_peers():
            return
        try:
            if payload := self._watch_message(peer, event.message):
                await self.socket.append(payload)
        except (ValueError, OSError, TypeError, sqlite3.Error) as exc:
            await self.socket.set_ready(False)
            logger.warning("Watched Telegram message could not be recorded (%s)", type(exc).__name__)

    async def _watch_history(self, peer, minimum):
        if peer not in self.spool.watched_peers() and peer not in self.watch_chats:
            raise PeerSubscriptionError("peer_unresolved")
        target = await self._watch_target(peer)
        rows = await safe_call(
            self._client.get_messages, target, min_id=minimum, reverse=True,
            limit=WATCH_HISTORY_LIMIT + 1, operation_type="api",
        )
        recovered = []
        for message in sorted(rows[:WATCH_HISTORY_LIMIT], key=lambda item: item.id):
            if not isinstance(message, types.Message) or message.id <= minimum:
                continue
            if peer in self.watch_chats:
                if utils.get_peer_id(message.peer_id) != peer:
                    continue
                payload = self._channel_reply(peer, message)
                if payload is not None:
                    # Let the regular dispatcher verify the publication and transcribe media.
                    await self.socket.append(payload)
                    payload = {key: value for key, value in payload.items() if key != "text"}
            else:
                payload = self._watch_message(peer, message)
            if payload is not None:
                key = self.spool.message_key(payload)
                event = self.spool.envelope(payload, 0, key, message.date.timestamp())
                recovered.append(event)
        return {"chat_id": peer, "after_message_id": minimum, "events": recovered,
                "complete": len(rows) <= WATCH_HISTORY_LIMIT}

    async def _on_voice_message(self, event):
        await self.voice.observe(event, self._client, self.socket)

    async def _on_channel_message(self, event):
        peer = event.chat_id
        if peer not in self.watch_chats:
            return
        try:
            async with self._channel_lock:
                message = event.message
                if self.socket.ready and (message.id > self._startup_checkpoints[peer]
                                          or message.date >= self._started_at):
                    await self._record_channel_message(peer, message)
        except Exception as exc:
            await self.socket.set_ready(False)
            logger.warning("Telegram channel event could not be recorded (%s)", type(exc).__name__)

    async def _record_channel_message(self, peer: int, message):
        if (not isinstance(message.peer_id, types.PeerChannel)
                or utils.get_peer_id(message.peer_id) != peer):
            raise ValueError("channel message peer mismatch")
        if isinstance(message, types.Message):
            if payload := self._channel_reply(peer, message):
                await self.socket.append(payload)
        self.spool.advance_checkpoint(peer, message.id)

    def _channel_reply(self, peer: int, message):
        sender = message.from_id
        reply = message.reply_to
        if (message.out is True and sender in (None, types.PeerUser(self.account_id))
                and message.via_bot_id is None and getattr(message, "via_business_bot_id", None) is None
                and message.fwd_from is None and isinstance(reply, types.MessageReplyHeader)
                and reply.reply_to_msg_id and reply.reply_to_peer_id in (None, message.peer_id)):
            return {
                "kind": "channel_owner_reply", "chat_id": peer, "message_id": message.id,
                "sender_id": sender.user_id if sender is not None else None, "outgoing": True,
                "reply_to_message_id": reply.reply_to_msg_id, "date": message.date.isoformat(),
                "text": (message.message or "")[:4096], "has_media": message.media is not None,
                "media_type": type(message.media).__name__ if message.media else None,
            }
        return None

    async def _on_reaction(self, update):
        if isinstance(update, types.UpdateEditMessage):
            message = update.message
            if not isinstance(message, types.Message):
                return
            peer, message_id, reactions = message.peer_id, message.id, message.reactions
        else:
            message = None
            peer, message_id, reactions = update.peer, update.msg_id, update.reactions
        if not isinstance(peer, types.PeerUser) or peer.user_id == self.account_id:
            return
        if reactions is None or not any(
            item.reaction == OWNER_REACTION for item in reactions.results
        ):
            return

        source = type(update).__name__
        context = f"source={source} chat_id={peer.user_id} message_id={message_id}"
        selected = extract_own_reactions(reactions)
        if selected is not None and OWNER_REACTION not in selected:
            logger.info("Telegram DM 👾 ignored (%s reason=not_selected)", context)
            return
        try:
            update_date = own_reaction_date(reactions, self.account_id, OWNER_REACTION)
            needs_read = message is None or selected is None or update_date is None
            logger.info("Telegram DM 👾 received (%s exact_read=%s)", context, needs_read)
            if needs_read:
                async with self._reaction_reads:
                    message = await safe_call(
                        self._client.get_messages, peer, ids=message_id, operation_type="api",
                    )
            await self._record_reaction(peer, message_id, update_date, message, context)
        except Exception as exc:
            logger.warning("Telegram DM 👾 verification failed (%s error=%s)",
                           context, type(exc).__name__)

    async def _record_reaction(self, peer, message_id: int, update_date, message, context: str):
        if (not isinstance(message, types.Message) or message.id != message_id
                or message.peer_id != peer):
            logger.info("Telegram DM 👾 ignored (%s reason=message_unverified)", context)
            return
        full = message.reactions
        if OWNER_REACTION not in (extract_own_reactions(full) or ()):
            logger.info("Telegram DM 👾 ignored (%s reason=selection_unverified)", context)
            return
        date = own_reaction_date(full, self.account_id, OWNER_REACTION) or update_date
        # A text edit can carry the owner's previous reaction. Use the reaction's own date.
        if date is None:
            logger.info("Telegram DM 👾 ignored (%s reason=owner_date_missing)", context)
            return
        if date < self._started_at:
            logger.info("Telegram DM 👾 ignored (%s reason=before_start)", context)
            return
        inserted = await self.socket.append({
            "kind": "owner_reaction", "chat_id": peer.user_id, "message_id": message_id,
            "reactor_id": self.account_id, "emoji": OWNER_REACTION_EMOJI,
            "outgoing": bool(message.out), "message_date": message.date.isoformat(),
            "reaction_date": date.astimezone(timezone.utc).isoformat(),
            "message_text": (message.message or "")[:4096],
        })
        if inserted:
            logger.info("Telegram DM 👾 recorded (%s)", context)
        else:
            logger.info("Telegram DM 👾 ignored (%s reason=duplicate_revision)", context)
