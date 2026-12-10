#!/usr/bin/env python3
"""Dispatch Telegram owner reactions and material replies from the local READ socket."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tganalytics"))

from tganalytics.dispatcher import (  # noqa: E402
    DEFAULT_SOCKET,
    DEFAULT_STATE,
    READ_URL,
    DispatchError,
    TelegramScope,
    diagnostic,
)
from tganalytics.dispatcher.bb_runner import BB  # noqa: E402
from tganalytics.dispatcher.daemon import Dispatcher, event_revision  # noqa: E402
from tganalytics.dispatcher.hermes_bridge import HermesBridge, INBOUND, VERSION  # noqa: E402
from tganalytics.infra.event_socket import read_event_socket  # noqa: E402
from tganalytics.dispatcher.registry import Registry  # noqa: E402
from tganalytics.dispatcher.voice_reply import DEFAULT_ASR_URL  # noqa: E402


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--project", required=True, help="Private BB project ID")
    cli.add_argument(
        "--workspace", type=Path, required=True, help="Local BB environment path"
    )
    cli.add_argument(
        "--machine", help="BB host ID for local workspace and thread routing"
    )
    cli.add_argument(
        "--bb", default=os.environ.get("BB_CLI") or "bb", metavar="EXECUTABLE"
    )
    cli.add_argument(
        "--event-socket",
        type=Path,
        default=os.environ.get("TG_EVENT_SOCKET", DEFAULT_SOCKET),
    )
    cli.add_argument(
        "--state-dir",
        type=Path,
        default=os.environ.get("TG_MATERIALS_STATE_DIR", DEFAULT_STATE),
    )
    cli.add_argument("--read-url", default=os.environ.get("TG_READ_MCP_URL", READ_URL))
    cli.add_argument("--asr-url", default=os.environ.get("TG_LOCAL_ASR_URL", DEFAULT_ASR_URL))
    cli.add_argument("--hermes-bridge", type=Path, default=os.environ.get("TG_HERMES_BRIDGE") or None)
    cli.add_argument("--legacy-reactions", action="store_true", help="Keep new reactions in BB")
    cli.add_argument("--audit-replay", action="store_true", help="Inspect retained event metadata without effects")
    return cli


async def audit(args, scope):
    path = str(args.event_socket.expanduser())
    head = await read_event_socket(path, limit=1)
    if head.get("account_id") != scope.owner_id or scope.channel_id not in head.get("peer_ids", ()):
        raise DispatchError("read_event_scope_unavailable")
    floor = max(head["retention_floor"], head["latest_seq"] - 50, 0)
    replay = await read_event_socket(path, after_seq=floor, limit=50)
    if replay.get("error") or head["stream_id"] != replay.get("stream_id"):
        raise DispatchError("read_event_stream_changed")
    counts = {}
    for event in replay["events"]:
        kind = event.get("kind")
        if event.get("version") == VERSION and (
            event_revision(event, scope) is not None
            or (kind == INBOUND and event.get("watch_message") is True and event.get("outgoing") is False)
        ):
            counts[kind] = counts.get(kind, 0) + 1
    print(json.dumps({"stream_id": head["stream_id"], "latest_seq": replay["latest_seq"],
                      "receiver_ready": replay["receiver_ready"], "eligible_events": counts}))


async def serve(args):
    scope = TelegramScope.from_env()
    if args.audit_replay:
        await audit(args, scope)
        return
    workspace = args.workspace.expanduser().resolve(strict=True)
    hermes = HermesBridge(args.hermes_bridge, scope) if args.hermes_bridge else None
    with Registry(args.state_dir, scope) as registry:
        daemon = Dispatcher(
            registry,
            BB(args.bb, args.project, workspace, args.machine),
            socket=str(args.event_socket.expanduser()),
            read_url=args.read_url,
            asr_url=args.asr_url,
            hermes=hermes,
            legacy_reactions=args.legacy_reactions,
        )
        task = asyncio.create_task(daemon.run())
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGTERM, task.cancel)
        try:
            await task
        except asyncio.CancelledError:
            pass
        finally:
            loop.remove_signal_handler(signal.SIGTERM)


def main():
    args = parser().parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("mcp").setLevel(logging.CRITICAL)
    try:
        asyncio.run(serve(args))
    except Exception as exc:
        logging.error("Telegram event dispatcher stopped (%s)", diagnostic(exc))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
