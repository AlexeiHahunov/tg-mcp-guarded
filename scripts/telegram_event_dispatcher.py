#!/usr/bin/env python3
"""Dispatch Telegram owner reactions and material replies from the local READ socket."""

from __future__ import annotations

import argparse
import asyncio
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
    TelegramScope,
    diagnostic,
)
from tganalytics.dispatcher.bb_runner import BB  # noqa: E402
from tganalytics.dispatcher.daemon import Dispatcher  # noqa: E402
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
    return cli


async def serve(args):
    workspace = args.workspace.expanduser().resolve(strict=True)
    with Registry(args.state_dir, TelegramScope.from_env()) as registry:
        daemon = Dispatcher(
            registry,
            BB(args.bb, args.project, workspace, args.machine),
            socket=str(args.event_socket.expanduser()),
            read_url=args.read_url,
            asr_url=args.asr_url,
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
