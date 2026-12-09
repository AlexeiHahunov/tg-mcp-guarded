#!/usr/bin/env python3
"""Run the Telegram voice worker without a Telegram session."""

import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tganalytics"))

from tganalytics.dispatcher import DEFAULT_SOCKET, READ_URL  # noqa: E402
from tganalytics.infra.voice_ipc import VoiceScope, private_dir, process_lock  # noqa: E402
from tganalytics.voice_worker import VoiceWorker  # noqa: E402
from tganalytics.voice_worker.queue import VoiceQueue  # noqa: E402


async def serve():
    scope = VoiceScope.from_env("TG_VOICE_MODE", int(os.environ.get("TG_EVENT_ACCOUNT_ID", "0")))
    if scope.mode == "off":
        raise ValueError("voice worker requires an active voice mode")
    state = private_dir(Path(os.environ["TG_VOICE_WORKER_STATE_DIR"]).expanduser())
    with process_lock(state / "worker.lock"):
        queue = VoiceQueue(state / "state.sqlite3", scope)
        try:
            async with httpx.AsyncClient(
                trust_env=False,
                follow_redirects=False,
                timeout=httpx.Timeout(120, connect=3),
            ) as http:
                worker = VoiceWorker(
                    queue,
                    Path(os.environ.get("TG_EVENT_SOCKET", DEFAULT_SOCKET)).expanduser(),
                    os.environ.get("TG_READ_MCP_URL", READ_URL),
                    Path(os.environ["TG_VOICE_DELIVERY_SOCKET"]).expanduser(),
                    Path(os.environ["TG_VOICE_SPOOL_DIR"]).expanduser(),
                    http,
                )
                task = asyncio.create_task(worker.run())
                loop = asyncio.get_running_loop()
                loop.add_signal_handler(signal.SIGTERM, task.cancel)
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                finally:
                    loop.remove_signal_handler(signal.SIGTERM)
        finally:
            queue.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("mcp").setLevel(logging.CRITICAL)
    try:
        asyncio.run(serve())
    except Exception as exc:
        logging.error("Telegram voice worker stopped (%s)", type(exc).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
