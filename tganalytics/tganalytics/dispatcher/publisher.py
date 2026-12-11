"""Publish local documents with guarded Actions calls and independent READ receipts."""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import secrets
import stat
import tempfile
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from . import DispatchError
from .hermes_bridge import NATIVE_PUBLICATION_PREFIX, hermes_material
from .mcp_client import call, exact_message, tool_session
from .registry import Registry, json_data

KINDS = ("presentation", "brief", "proposal", "pdf", "report", "other")
MAX_FILE_BYTES = 20 * 1024 * 1024
MAX_TEXT_UNITS = 3900
MAX_CAPTION_UNITS = 950
REF_PATTERN = re.compile(r"ref ([0-9a-f]{20})")
KEY_PATTERN = re.compile(r"[a-zA-Z0-9_.:-]{1,128}")
THREAD_PATTERN = re.compile(r"thr_[a-zA-Z0-9_-]+")


@dataclass(frozen=True)
class Draft:
    title: str
    kind: str
    files: tuple[Path, ...]
    summary: str
    source_thread_id: str | None
    task_key: str | None
    workspace: Path
    reply_to: int = 0
    parent_material_id: str | None = None
    context_file: Path | None = None


@dataclass(frozen=True)
class Document:
    original: Path
    staged: Path
    size: int
    sha256: str


def publication_reference(text) -> str | None:
    match = (
        REF_PATTERN.fullmatch(text.rsplit("\n", 1)[-1])
        if isinstance(text, str)
        else None
    )
    return match[1] if match else None


def channel_parent(raw: dict, channel_id: int) -> int:
    reply = raw.get("reply_to") or {}
    peer = reply.get("reply_to_peer_id")
    if peer and peer.get("channel_id") != -channel_id - 1_000_000_000_000:
        return 0
    value = reply.get("reply_to_msg_id")
    return value if type(value) is int and value > 0 else 0


def _stage_files(files, directory, *, native_workspace=None):
    documents = []
    for part, supplied in enumerate(files):
        original = supplied.expanduser().resolve(strict=True)
        if native_workspace is not None and (
            original != supplied or not original.is_relative_to(native_workspace)
        ):
            raise DispatchError("artifact_outside_native_workspace")
        if not original.is_file():
            raise DispatchError("artifact_requires_regular_file")
        with original.open("rb") as source:
            before = os.fstat(source.fileno())
            if (
                not stat.S_ISREG(before.st_mode)
                or not 0 < before.st_size <= MAX_FILE_BYTES
            ):
                raise DispatchError("artifact_size_out_of_range")
            folder = directory / str(part)
            folder.mkdir(mode=0o700)
            staged = folder / original.name
            digest = hashlib.sha256()
            copied = 0
            with staged.open("xb") as target:
                while data := source.read(1024 * 1024):
                    copied += len(data)
                    if copied > MAX_FILE_BYTES:
                        raise DispatchError("artifact_size_out_of_range")
                    digest.update(data)
                    target.write(data)
            after = os.fstat(source.fileno())
            if before.st_size != copied or before.st_mtime_ns != after.st_mtime_ns:
                raise DispatchError("artifact_changed_during_read")
        documents.append(Document(original, staged, copied, digest.hexdigest()))
    return documents


def _checked_body(body, reference, *, has_file):
    text = f"{body.strip()}\n\nref {reference}"
    limit = MAX_CAPTION_UNITS if has_file else MAX_TEXT_UNITS
    if len(text.encode("utf-16-le")) // 2 > limit:
        raise DispatchError(
            "material_caption_too_long" if has_file else "material_text_too_long"
        )
    return text


async def check_owner(session, owner_id):
    status = await call(session, "tg_auth_status")
    if (
        status.get("authorized") is not True
        or (status.get("account") or {}).get("id") != owner_id
    ):
        raise DispatchError("telegram_owner_account_required")


async def check_actions(session, scope):
    await check_owner(session, scope.owner_id)
    policy = await call(session, "tg_get_actions_policy")
    guards = (
        "actions_enabled",
        "require_allowlist",
        "require_confirmation_text",
        "require_approval_code",
        "idempotency_enabled",
        "enforce_action_process",
        "direct_telethon_write_guard",
    )
    if any(policy.get(name) is not True for name in guards) or policy.get(
        "unsafe_override"
    ):
        raise DispatchError("guarded_action_policy_required")
    if str(scope.channel_id) not in policy.get("allowed_targets", []):
        raise DispatchError("materials_channel_missing_from_actions_allowlist")
    return policy


async def preview_action(actions, tool, args):
    preview = await call(actions, tool, dry_run=True, **args)
    if preview.get("success") is not True or preview.get("dry_run") is not True:
        raise DispatchError("actions_preview_rejected")
    if not preview.get("approval_code") or not preview.get(
        "confirmation_text_required"
    ):
        raise DispatchError("actions_preview_missing_approval")
    if not all(
        type(preview.get(key)) is int
        for key in (
            "approval_execute_after_ts",
            "approval_expires_at_ts",
            "approval_min_age_sec",
        )
    ):
        raise DispatchError("actions_invalid_approval_window")
    return preview


async def _history(read, channel_id, **bounds):
    reply = await call(read, "tg_get_messages", group=str(channel_id), **bounds)
    messages = reply.get("messages")
    if not isinstance(messages, list):
        raise DispatchError("channel_history_unavailable")
    return messages


async def _recover_message(read, intent):
    """The unique caption reference permits read-only recovery of a lost receipt."""
    offset = 0
    matches = []
    floor = intent["after_message_id"]
    while True:
        messages = await _history(
            read, intent["chat_id"], limit=100, min_id=floor, offset_id=offset
        )
        if not messages:
            break
        for message in messages:
            if (
                message["id"] > floor
                and publication_reference(message.get("text")) == intent["reference"]
                and (message.get("reply_to_msg_id") or 0) == intent["reply_to_msg_id"]
            ):
                matches.append(message["id"])
        next_offset = min(message["id"] for message in messages)
        if next_offset <= floor:
            break
        if offset and next_offset >= offset:
            raise DispatchError("channel_history_cursor_did_not_advance")
        offset = next_offset
    if len(matches) != 1:
        raise DispatchError("publication_outcome_unknown")
    return matches[0]


async def _verify_message(read, message_id, intent, document, directory, scope):
    for attempt in range(5):
        exact = await exact_message(read, scope.channel_id, message_id)
        if exact is not None:
            break
        await asyncio.sleep(0.25 * 2**attempt)
    if exact is None:
        raise DispatchError("published_message_not_visible_to_read")
    raw = exact["raw_message"]
    author = raw.get("from_id")
    if (
        raw.get("out") is not True
        or (author is not None and author.get("user_id") != scope.owner_id)
        or channel_parent(raw, scope.channel_id) != intent["reply_to_msg_id"]
        or publication_reference(raw.get("message")) != intent["reference"]
    ):
        raise DispatchError("published_message_readback_mismatch")
    if document is None:
        return
    remote = (raw.get("media") or {}).get("document") or {}
    if remote.get("size") != document.size:
        raise DispatchError("published_document_size_mismatch")
    with tempfile.TemporaryDirectory(dir=directory, prefix="read-back-") as destination:
        result = await call(
            read,
            "tg_download_media",
            group=str(scope.channel_id),
            message_id=message_id,
            output_dir=destination,
        )
        saved = Path(result.get("path") or destination).resolve()
        if (
            result.get("success") is not True
            or not saved.is_relative_to(destination)
            or not saved.is_file()
            or saved.stat().st_size != document.size
        ):
            raise DispatchError("published_document_not_downloadable")
        with saved.open("rb") as handle:
            if hashlib.file_digest(handle, "sha256").hexdigest() != document.sha256:
                raise DispatchError("published_document_digest_mismatch")


def _tool_args(document, caption, reply_to, channel_id):
    base = dict(group=str(channel_id), reply_to_message_id=reply_to)
    if document is None:
        return "tg_send_message", dict(base, message_text=caption)
    return "tg_send_file", dict(
        base, file_path=str(document.staged), caption=caption, force_document=True
    )


def _ready_at(preview):
    # Actions returns integer timestamps while issuance time is fractional.
    return preview["approval_execute_after_ts"] + bool(preview["approval_min_age_sec"])


async def wait_for_approvals(previews):
    opens = max(_ready_at(preview) for preview in previews)
    closes = min(preview["approval_expires_at_ts"] for preview in previews)
    if max(opens, time.time()) >= closes:
        raise DispatchError("actions_approval_window_closed")
    await asyncio.sleep(max(0, opens - time.time()))


async def _send_parts(
    registry, read, actions, *, key, fingerprint, parts, intents, reply_to
):
    channel_id = registry.scope.channel_id
    ids = {}
    pending = []
    for part, document, body in parts:
        intent = intents.get(part)
        if intent is not None:
            message_id = intent["message_id"]
            if message_id is None:
                message_id = await _recover_message(read, intent)
            ids[part] = message_id
            continue
        reference = secrets.token_hex(10)
        caption = _checked_body(body, reference, has_file=document is not None)
        tool, args = _tool_args(document, caption, reply_to, channel_id)
        approval = await preview_action(actions, tool, args)
        pending.append((part, document is not None, reference, tool, args, approval))

    if not pending:
        return ids

    await wait_for_approvals([approval for *_, approval in pending])
    for part, has_document, reference, tool, args, approval in pending:
        head = await _history(read, channel_id, limit=1)
        if time.time() >= approval["approval_expires_at_ts"]:
            approval = await preview_action(actions, tool, args)
            await wait_for_approvals([approval])
        intent = registry.start_send(
            key=key,
            part=part,
            fingerprint=fingerprint,
            reference=reference,
            reply_to=reply_to,
            has_file=has_document,
            after_id=head[0]["id"] if head else 0,
        )
        try:
            sent = await call(
                actions,
                tool,
                confirm=True,
                confirmation_text=approval["confirmation_text_required"],
                approval_code=approval["approval_code"],
                **args,
            )
        except Exception:
            raise DispatchError("publication_outcome_unknown") from None
        message_id = sent.get("message_id")
        if (
            sent.get("success") is not True
            or type(message_id) is not int
            or message_id <= 0
        ):
            if sent.get("sent") is False:
                registry.release_send(intent)
                raise DispatchError("actions_send_rejected")
            raise DispatchError("publication_outcome_unknown")
        if message_id <= intent["after_message_id"]:
            raise DispatchError("publication_receipt_precedes_channel_head")
        registry.record_message(intent, message_id)
        ids[part] = message_id
    return ids


async def publish(
    registry: Registry,
    draft: Draft,
    *,
    read_url,
    actions_url,
    publish_key: str | None = None,
    dry_run=False,
    hermes=None,
):
    scope = registry.scope
    if (
        not draft.title.strip()
        or draft.kind not in KINDS
        or draft.reply_to < 0
        or (
            draft.source_thread_id
            and not THREAD_PATTERN.fullmatch(draft.source_thread_id)
        )
        or (publish_key is not None and not KEY_PATTERN.fullmatch(publish_key))
    ):
        raise DispatchError("invalid_material_arguments")
    workspace = draft.workspace.expanduser().resolve(strict=True)
    if not workspace.is_dir():
        raise DispatchError("workspace_directory_not_found")
    context_file = None
    if draft.context_file is not None:
        supplied = draft.context_file.expanduser()
        if not supplied.is_absolute():
            raise DispatchError("material_context_requires_absolute_path")
        try:
            context_file = supplied.resolve(strict=True)
        except OSError:
            raise DispatchError("material_context_requires_regular_file") from None
        if not context_file.is_file():
            raise DispatchError("material_context_requires_regular_file")
    with registry.lock("publisher", wait_seconds=55), tempfile.TemporaryDirectory(
        dir=registry.directory, prefix="stage-"
    ) as staging:
        directory = Path(staging)
        native_workspace = (
            workspace
            if publish_key and publish_key.startswith(NATIVE_PUBLICATION_PREFIX)
            else None
        )
        documents = _stage_files(draft.files, directory, native_workspace=native_workspace)
        metadata = {
            "title": draft.title.strip(),
            "kind": draft.kind,
            "artifact_paths": [str(item.original) for item in documents],
            "artifact_sha256": [item.sha256 for item in documents],
            "source_thread_id": draft.source_thread_id,
            "task_key": draft.task_key,
            "workspace_dir": str(workspace),
            "summary": draft.summary.strip(),
            "parent_material_id": draft.parent_material_id,
            "reply_to_message_id": draft.reply_to,
        }
        # Preserve fingerprints of publications made without local context.
        if context_file is not None:
            metadata["context_file"] = str(context_file)
        fingerprint = hashlib.sha256(json_data(metadata).encode()).hexdigest()
        key = publish_key or fingerprint
        previous = registry.publication(key)
        intents = registry.intents(key)
        if (previous and previous["fingerprint"] != fingerprint) or any(
            row["fingerprint"] != fingerprint for row in intents.values()
        ):
            raise DispatchError("publish_key_already_bound_to_different_material")
        relay_to_hermes = hermes_material(draft.task_key) and not dry_run
        if relay_to_hermes:
            if hermes is None:
                raise DispatchError("hermes_material_route_unavailable")
            prepare = {"publish_key": key, "task_key": draft.task_key}
            if not draft.task_key.startswith("hermes:epic:"):
                drafts = [
                    item
                    for item in documents
                    if item.original.name == "epic-draft.md"
                    and item.original.parent.parent.name == "epic-draft"
                ]
                if drafts:
                    if len(documents) != 1:
                        raise DispatchError("epic_draft_requires_one_attachment")
                    prepare["epic_draft"] = {
                        "path": str(drafts[0].original),
                        "sha256": drafts[0].sha256,
                    }
            await hermes.request("prepare_publication", **prepare)
        if previous is not None:
            if relay_to_hermes:
                await hermes.request("register_publication", receipt=hermes.receipt(previous))
            return dict(previous, already_published=True)

        headline = "\n\n".join(filter(None, (metadata["title"], metadata["summary"])))
        parts = [(0, documents[0] if documents else None, headline)]
        parts.extend(
            (part, document, document.original.name)
            for part, document in enumerate(documents[1:], 1)
        )
        headline_length = len(_checked_body(headline, "0" * 20, has_file=bool(documents)))
        for _, _, body in parts[1:]:
            _checked_body(body, "0" * 20, has_file=True)

        revision = 1
        if draft.parent_material_id:
            parent = registry.material(draft.parent_material_id)
            if parent is None:
                raise DispatchError("parent_material_not_found")
            revision = parent["revision"] + 1
        if dry_run:
            return dict(
                metadata,
                dry_run=True,
                revision=revision,
                chat_id=scope.channel_id,
                publish_key=key,
            )

        async with tool_session(read_url) as read, tool_session(actions_url) as actions:
            await check_owner(read, scope.owner_id)
            if not intents or any(part not in intents for part, _, _ in parts):
                policy = await check_actions(actions, scope)
                configured_limit = policy.get("max_message_len")
                if (
                    not documents
                    and type(configured_limit) is int
                    and headline_length > configured_limit
                ):
                    raise DispatchError("actions_message_limit_below_material_length")
            if (
                draft.reply_to
                and await exact_message(read, scope.channel_id, draft.reply_to) is None
            ):
                raise DispatchError("material_reply_target_not_found")
            common = dict(key=key, fingerprint=fingerprint, intents=intents)
            ids = await _send_parts(
                registry,
                read,
                actions,
                **common,
                parts=parts[:1],
                reply_to=draft.reply_to,
            )
            root = ids[0]
            intent = registry.intents(key)[0]
            await _verify_message(read, root, intent, parts[0][1], directory, scope)
            registry.record_message(intent, root)
            ids.update(
                await _send_parts(
                    registry, read, actions, **common, parts=parts[1:], reply_to=root
                )
            )
            current = registry.intents(key)
            for part, document, _ in parts[1:]:
                intent = current[part]
                await _verify_message(
                    read, ids[part], intent, document, directory, scope
                )
                registry.record_message(intent, ids[part])

        result = registry.finalize(
            metadata,
            key=key,
            material_id=uuid.uuid4().hex,
            fingerprint=fingerprint,
            revision=revision,
            created_at=datetime.now(timezone.utc).isoformat(),
            ids=[ids[part] for part, _, _ in parts],
        )
        if relay_to_hermes:
            await hermes.request("register_publication", receipt=hermes.receipt(result))
        return dict(result, already_published=False)
