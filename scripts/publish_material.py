#!/usr/bin/env python3
"""Publish a registered material to the owner's private tasks and briefs channel."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tganalytics"))

from tganalytics.dispatcher import (  # noqa: E402
    ACTIONS_URL,
    DEFAULT_STATE,
    READ_URL,
    DispatchError,
    TelegramScope,
    diagnostic,
)
from tganalytics.dispatcher.hermes_bridge import (  # noqa: E402
    NATIVE_PUBLICATION_PREFIX,
    HermesBridge,
    StdioHermesBridge,
    hermes_material,
)
from tganalytics.dispatcher.publisher import KINDS, Draft, publish  # noqa: E402
from tganalytics.dispatcher.registry import Registry  # noqa: E402


def parser():
    cli = argparse.ArgumentParser(prog="tg-publish-material", description=__doc__)
    cli.add_argument("--title", required=True)
    cli.add_argument("--kind", required=True, choices=KINDS)
    cli.add_argument(
        "--file", action="append", type=Path, default=[], help="Repeat for each file"
    )
    cli.add_argument(
        "--context-file", type=Path, help="Absolute path to local context for replies"
    )
    cli.add_argument(
        "--summary", default="", help="Brief introduction or a text-only material"
    )
    cli.add_argument("--source-thread", default=os.environ.get("BB_THREAD_ID"))
    cli.add_argument("--task-key")
    bridge = cli.add_mutually_exclusive_group()
    bridge.add_argument(
        "--hermes-bridge", type=Path, default=os.environ.get("TG_HERMES_BRIDGE") or None
    )
    bridge.add_argument("--hermes-stdio", action="store_true", help=argparse.SUPPRESS)
    cli.add_argument("--workspace", type=Path, default=Path.cwd())
    cli.add_argument(
        "--publish-key", help="Stable key to reuse after an interrupted publication"
    )
    cli.add_argument("--reply-to", type=int, default=0, metavar="MESSAGE_ID")
    cli.add_argument("--parent-material-id")
    cli.add_argument(
        "--channel", type=int, help="Assert the configured materials channel ID"
    )
    cli.add_argument("--force", action="store_true", help="Use a new publication key")
    cli.add_argument(
        "--dry-run", action="store_true", help="Validate locally without contacting MCP"
    )
    cli.add_argument(
        "--state-dir",
        type=Path,
        default=os.environ.get("TG_MATERIALS_STATE_DIR", DEFAULT_STATE),
    )
    cli.add_argument("--read-url", default=os.environ.get("TG_READ_MCP_URL", READ_URL))
    cli.add_argument(
        "--actions-url", default=os.environ.get("TG_ACTIONS_MCP_URL", ACTIONS_URL)
    )
    return cli


def main():
    args = parser().parse_args()
    logging.getLogger("mcp").setLevel(logging.CRITICAL)
    key = args.publish_key
    if args.force:
        key = "force-" + uuid.uuid4().hex
        print(f"publish_key={key}", file=sys.stderr)
    draft = Draft(
        args.title,
        args.kind,
        tuple(args.file),
        args.summary,
        args.source_thread,
        args.task_key,
        args.workspace,
        args.reply_to,
        args.parent_material_id,
        args.context_file,
    )
    try:
        scope = TelegramScope.from_env()
        if args.channel is not None and args.channel != scope.channel_id:
            raise DispatchError("materials_channel_does_not_match_configuration")
        hermes = None
        if args.hermes_stdio:
            if not (
                key
                and key.startswith(NATIVE_PUBLICATION_PREFIX)
                and hermes_material(args.task_key)
                and not args.dry_run
            ):
                raise DispatchError("invalid_native_publication_arguments")
            hermes = StdioHermesBridge(scope)
        elif args.hermes_bridge and hermes_material(args.task_key) and not args.dry_run:
            hermes = HermesBridge(args.hermes_bridge, scope)
        with Registry(args.state_dir, scope) as registry:
            result = asyncio.run(
                publish(
                    registry,
                    draft,
                    read_url=args.read_url,
                    actions_url=args.actions_url,
                    publish_key=key,
                    dry_run=args.dry_run,
                    hermes=hermes,
                )
            )
    except Exception as exc:
        print(
            json.dumps(
                {"success": False, "error": diagnostic(exc), "publish_key": key}
            ),
            file=sys.stdout if args.hermes_stdio else sys.stderr,
        )
        return 1
    if args.hermes_stdio:
        result = hermes.receipt(result) | {"already_published": result["already_published"]}
    print(
        json.dumps(
            dict(result, success=True, chat_id=scope.channel_id), ensure_ascii=False
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
