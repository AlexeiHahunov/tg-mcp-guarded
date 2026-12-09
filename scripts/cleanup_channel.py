#!/usr/bin/env python3
"""List or remove specific posts in the configured private materials channel."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tganalytics"))

from tganalytics.dispatcher import (  # noqa: E402
    ACTIONS_URL, READ_URL, DispatchError, TelegramScope, diagnostic,
)
from tganalytics.dispatcher.mcp_client import call, tool_session  # noqa: E402
from tganalytics.dispatcher.publisher import (  # noqa: E402
    check_actions, check_owner, preview_action, wait_for_approvals,
)

BATCH_SIZE = 100


def keep_ids(value: str) -> set[int]:
    try:
        ids = {int(item) for item in value.split(",")}
    except ValueError:
        raise argparse.ArgumentTypeError("expected comma-separated message IDs") from None
    if not ids or min(ids) <= 0:
        raise argparse.ArgumentTypeError("expected positive message IDs")
    return ids


def delete_ranges(value: str) -> list[tuple[int, int]]:
    try:
        ranges = []
        for item in value.split(","):
            first, separator, last = item.partition("-")
            bounds = int(first), int(last if separator else first)
            if not 0 < bounds[0] <= bounds[1]:
                raise ValueError
            ranges.append(bounds)
    except ValueError:
        raise argparse.ArgumentTypeError("expected comma-separated message IDs or closed ranges") from None
    return ranges


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--channel", type=int, required=True, help="Assert configured channel ID")
    cli.add_argument("--keep-ids", type=keep_ids, required=True)
    cli.add_argument("--delete-ids", type=delete_ranges, help="Approved message IDs and closed ranges, required for --apply")
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="List posts using READ only")
    mode.add_argument("--apply", action="store_true", help="Delete unkept posts through Actions")
    cli.add_argument("--read-url", default=os.environ.get("TG_READ_MCP_URL", READ_URL))
    cli.add_argument("--actions-url", default=os.environ.get("TG_ACTIONS_MCP_URL", ACTIONS_URL))
    return cli


async def channel_ids(read, channel):
    ids = set()
    offset = 0
    while True:
        result = await call(
            read, "tg_get_messages", group=str(channel), limit=BATCH_SIZE, offset_id=offset,
        )
        rows = result.get("messages")
        if (
            (result.get("read_outcome") or {}).get("source_read") is not True
            or not isinstance(rows, list)
            or result.get("count") != len(rows)
        ):
            raise DispatchError("channel_cleanup_history_incomplete")
        if not rows:
            return ids
        page = [row.get("id") for row in rows]
        if (
            any(type(value) is not int or value <= 0 for value in page)
            or len(set(page)) != len(page)
            or (offset and max(page) >= offset)
        ):
            raise DispatchError("channel_cleanup_history_cursor_invalid")
        ids.update(page)
        offset = min(page)


def ranges(ids):
    result = []
    start = end = None
    for value in ids:
        if end is None:
            start = end = value
        elif value == end + 1:
            end = value
        else:
            result.append(str(start) if start == end else f"{start}-{end}")
            start = end = value
    if end is not None:
        result.append(str(start) if start == end else f"{start}-{end}")
    return result


def _check_delete_receipt(result, args, *, dry_run):
    if (
        result.get("success") is not True
        or result.get("dry_run") is not dry_run
        or result.get("target") != args["group"]
        or result.get("message_ids") != args["message_ids"]
        or result.get("revoke") is not True
    ):
        raise DispatchError(
            "channel_cleanup_preview_mismatch" if dry_run else "channel_cleanup_delete_unverified"
        )


async def delete_posts(actions, channel, ids):
    tool = "tg_delete_messages"
    for index in range(0, len(ids), BATCH_SIZE):
        args = {
            "group": str(channel),
            "message_ids": ids[index : index + BATCH_SIZE],
            "revoke": True,
        }
        approval = await preview_action(actions, tool, args)
        _check_delete_receipt(approval, args, dry_run=True)
        await wait_for_approvals([approval])
        deleted = await call(
            actions,
            tool,
            **args,
            dry_run=False,
            confirm=True,
            confirmation_text=approval["confirmation_text_required"],
            approval_code=approval["approval_code"],
        )
        _check_delete_receipt(deleted, args, dry_run=False)
        if index + BATCH_SIZE < len(ids):
            await asyncio.sleep(1)


async def cleanup(args, scope):
    if args.channel != scope.channel_id:
        raise DispatchError("materials_channel_does_not_match_configuration")
    if args.apply and not args.delete_ids:
        raise DispatchError("channel_cleanup_delete_ids_required")
    async with tool_session(args.read_url) as read:
        await check_owner(read, scope.owner_id)
        before = await channel_ids(read, args.channel)
        if missing := args.keep_ids - before:
            missing_ids = ",".join(map(str, sorted(missing)))
            raise DispatchError(f"channel_cleanup_keep_ids_missing:{missing_ids}")
        remove = before - args.keep_ids
        if args.delete_ids:
            selected = {
                mid for mid in before if any(first <= mid <= last for first, last in args.delete_ids)
            }
            if selected & args.keep_ids:
                raise DispatchError("channel_cleanup_delete_ids_overlap_keep_ids")
            remove = selected
        remove = sorted(remove)
        plan = {
            "channel_id": args.channel,
            "keep_ids": sorted(args.keep_ids),
            "delete_count": len(remove),
            "delete_ranges": ranges(remove),
            "dry_run": args.dry_run,
        }
        if args.dry_run:
            return plan
        if remove:
            async with tool_session(args.actions_url) as actions:
                await check_actions(actions, scope)
                await delete_posts(actions, args.channel, remove)
            after = await channel_ids(read, args.channel)
            if set(remove) & after or (before - set(remove)) - after:
                raise DispatchError("channel_cleanup_readback_mismatch")
        return dict(plan, readback_verified=True)


def main():
    args = parser().parse_args()
    logging.getLogger("mcp").setLevel(logging.CRITICAL)
    try:
        result = asyncio.run(cleanup(args, TelegramScope.from_env()))
    except Exception as exc:
        print(json.dumps({"success": False, "error": diagnostic(exc)}), file=sys.stderr)
        return 1
    print(json.dumps(dict(result, success=True)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
