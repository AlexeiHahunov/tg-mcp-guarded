#!/usr/bin/env python3
"""Measure voice caption limits or manage the specific Recall Business connection."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tganalytics"))

from tganalytics.infra.voice_ipc import VoiceRejected, positive_id, voice_request  # noqa: E402


def arguments():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--account-id", type=int, default=os.environ.get("TG_EVENT_ACCOUNT_ID"))
    cli.add_argument("--socket", type=Path, default=os.environ.get("TG_VOICE_DELIVERY_SOCKET"))
    commands = cli.add_subparsers(dest="command", required=True)
    commands.add_parser("get-limits")
    probe = commands.add_parser("probe-caption")
    probe.add_argument("--fixture-message-id", required=True, type=int)
    probe.add_argument("--document-id", required=True, type=int)
    probe.add_argument("--alphabet", choices=("ascii", "cyrillic", "emoji"))
    probe.add_argument("--length", type=int)
    probe.add_argument("--restore-only", action="store_true")
    commands.add_parser("business-status").add_argument("--bot-id", required=True, type=int)
    disconnect = commands.add_parser("disconnect-business")
    disconnect.add_argument("--bot-id", required=True, type=int)
    disconnect.add_argument("--confirm", action="store_true", required=True)
    args = cli.parse_args()
    if not positive_id(args.account_id):
        cli.error("--account-id or TG_EVENT_ACCOUNT_ID is required")
    if args.command in {"get-limits", "probe-caption"} and args.socket is None:
        cli.error("--socket or TG_VOICE_DELIVERY_SOCKET is required")
    if (
        args.command == "probe-caption"
        and not args.restore_only
        and (args.alphabet is None or args.length is None)
    ):
        cli.error("probe-caption requires --alphabet and --length or --restore-only")
    return args


async def run_business(args):
    # This operator process never exposes a Telegram write tool. It borrows
    # the configured ACTIONS session only while the normal role is stopped.
    os.environ["TG_WRITE_CONTEXT"] = "actions_mcp"
    os.environ["TG_ACTION_PROCESS"] = "1"
    os.environ["TG_BLOCK_DIRECT_TELETHON_WRITE"] = "1"
    os.environ["TG_ALLOW_DIRECT_TELETHON_WRITE"] = "0"
    os.environ["TG_ENFORCE_ACTION_PROCESS"] = "1"
    os.environ["TG_DIRECT_TELETHON_WRITE_ALLOWED_CONTEXTS"] = "actions_mcp"
    os.environ["TG_AUTH_BOOTSTRAP"] = "0"

    from tganalytics.infra.voice_telegram import owner_client, require_voice_session
    from tganalytics.infra.tele_client import _acquire_session_lock
    from mcp_voice_business import business_operation
    from mcp_server_common import MCPServerContext

    path = require_voice_session("actions")
    try:
        _acquire_session_lock(path)
    except RuntimeError:
        raise VoiceRejected("session_in_use") from None

    ctx = MCPServerContext(
        allow_session_switch=False,
        server_profile="actions",
        require_existing_auth=True,
    )
    try:
        client, _ = await owner_client(ctx, args.account_id)
        return await business_operation(
            client, args.bot_id, disconnect=args.command == "disconnect-business"
        )
    finally:
        await ctx.release_session()


async def run(args):
    if args.command == "get-limits":
        return await voice_request(
            args.socket.expanduser(), operation="get_limits", account_id=args.account_id
        )
    if args.command == "probe-caption":
        return await voice_request(
            args.socket.expanduser(),
            operation="probe_caption",
            account_id=args.account_id,
            chat_id=args.account_id,
            source_message_id=args.fixture_message_id,
            document_id=args.document_id,
            variant=args.alphabet,
            count=args.length,
            restore_only=args.restore_only,
        )
    return await run_business(args)


def main():
    os.umask(0o077)
    logging.disable(logging.CRITICAL)
    load_dotenv(dotenv_path=os.environ.get("TG_ENV_FILE") or None)
    args = arguments()
    try:
        result = asyncio.run(run(args))
    except VoiceRejected as exc:
        result = {"success": False, "error_code": str(exc)}
    except Exception as exc:
        result = {"success": False, "error_code": type(exc).__name__}
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("success") is True else 1


if __name__ == "__main__":
    raise SystemExit(main())
