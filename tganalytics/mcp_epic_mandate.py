"""Verify live epic mandates for ordinary Telegram direct messages."""

from __future__ import annotations

import base64
import hmac
import json
import os
import re
import stat
import time
import unicodedata
from contextlib import contextmanager
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
from typing import Annotated
from uuid import UUID

from pydantic import Field
from telethon.errors import FloodWaitError

from mcp_deal_delivery import (
    _already_reserved,
    _delivery_effect,
    _direct_target,
    _reserve,
    _store_receipt,
)
from mcp_deal_pages import ReadBlocked, message_record
from tganalytics.infra import tele_client
from tganalytics.infra.limiter import CircuitBreakerOpenError, safe_call
from tganalytics.infra.reply_budget import LocalQuotaExceeded
from tganalytics.infra.send_pacing import before_outgoing_dispatch

_SLUG = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
_CARD_ID = re.compile(r"t_[a-f0-9]{8,32}")
_HASH = re.compile(r"[a-f0-9]{64}")
_OWNER_REF = re.compile(
    r"(?:tg|telegram):-?[1-9][0-9]{0,18}:[1-9][0-9]{0,18}|bb:owner:[^\s\x00-\x1f]{1,480}"
)
_MAX_CONTEXT_BYTES = 128_000
_INT64_MAX = (1 << 63) - 1
_MANDATE_HEADER = (
    "Канал",
    "Адрес (ID)",
    "Имя / роль",
    "Цель переписки",
    "Уровень",
    "Источник согласия",
    "Действует до",
    "Статус",
)
_REVOCATION = re.compile(
    r"^[ \t]*(?:[-*][ \t]+)?Отозвать адресата:[ \t]*telegram:([0-9]{1,19})[ \t]*\r?$",
    re.IGNORECASE | re.MULTILINE,
)
_USERNAME_IN_LABEL = re.compile(r"(?<![\w@])@[A-Za-z][A-Za-z0-9_]{4,31}(?!\w)")

_GROUPED_THOUSANDS = r"\d{1,3}(?:[ \t]+\d{3}|[.,]\d{3})+"
_COUNT_OR_DURATION_UNIT = (
    r"человека?|людей|участник(?:ов|а)?|слушател(?:ей|я)|студент(?:ов|а)?|места?|"
    r"день|дня|дней|час(?:ов|а)?|минут[аы]?|секунд[аы]?|мин|сек|"
    r"недел[ьи]|месяц(?:ев|а)?|год[а]?|лет|"
    r"people|persons?|participants?|attendees?|students?|seats?|"
    r"seconds?|secs?|minutes?|mins?|hours?|hrs?|days?|weeks?|months?|years?"
)
# Keep a grouped amount together and allow explicit counts and durations, including ranges.
_BARE_AMOUNT = (
    r"\b(?<!\d[.,])(?:{grouped}(?![ \t]+\d{{3}}(?!\d))|\d{{5,}})"
    r"(?:[.,]\d+)?\b(?![.,]\d)"
    r"(?!\s*(?:[-–—]\s*(?:{grouped}|\d+)(?:[.,]\d+)?\s*)?-?(?:{unit})\b)"
).format(grouped=_GROUPED_THOUSANDS, unit=_COUNT_OR_DURATION_UNIT)

_SENSITIVE = {
    "money": re.compile(
        r"\b(?:деньг\w*|денег|денеж\w*|банк\w*|реквизит\w*|оплат\w*|плат[её]ж\w*|"
        r"предоплат\w*|оплач\w*|сч[её]т\s+(?:на|для)\s+оплат\w*|номер\w*\s+карт\w*|"
        r"(?:перевод\w*|переведи\w*|перечисл\w*)\s+(?:средств\w*|на\s+(?:карт\w*|сч[её]т\w*)|\d+)|"
        r"цен(?:а|ы|е|у|ой|ою|ам|ами|ах)?|стоимост\w*|бюджет\w*|"
        r"сколько\s+(?:это\s+)?(?:стоит|стоят|будет\s+стоить)|"
        r"смет(?:а|ы|е|у|ой|ою|ам|ами|ах)?|прайс\w*|скид(?:к\w*|ок)|тариф\w*|"
        r"ценник\w*|расцен(?:к\w*|ок)|поч[её]м|гонорар\w*|аванс\w*|заплат\w*|"
        r"(?:по)?деш[её]вле|дорого(?:вато)?|(?:бес)?платн\w*|"
        r"сумм(?:[ауы]|ой|ою|ам|ами|ах)?(?!\s+(?:балл\w*|очк\w*|чисел|часов|минут)\b)|"
        r"(?:по|о|к)\s+сумме|ставк\w*(?!\s+на\b)|ставок|"
        r"(?:ваш[ауи]|тво[яюи]|почасов\w*)\s+ставк\w*|"
        r"сколько\s+(?:(?:вы|ты|они|обычно)\s+){0,3}бер(?:[её](?:те|шь|т|м)|ут)"
        r"(?!\s+(?:человек|людей|участник\w*|(?:в\s+)?групп[уы]?)\b)|"
        r"сколько\s+(?:\w+\s+){0,4}обойд(?:[её]тся|утся)|обойд(?:[её]тся|утся)\s+в\s+\d+|"
        r"(?:выстав\w*|присл\w*|пришл\w*|вышл\w*|высл\w*|(?:при|вы)сыла\w*|отправ\w*|скин\w*)"
        r"(?:[,\s]+(?:мне|нам|тебе|вам|пожалуйста|сразу|завтра|новый|итоговый)){0,3}"
        r"[,\s]+сч[её]т[аы]?|"
        r"pay(?:s|ing|ment\w*)?|paid|invoice\w*|refund\w*|iban|swift\s+code|"
        r"credit\s+card|card\s+number|bank\s+(?:account|details)|(?:wire|money)\s+transfer|"
        r"pric(?:e[sd]?|ing)|cost(?:s|ed|ing)?|budget(?:s|ed|ing)?|quotes?|"
        r"discount(?:s|ed|ing)?|fees?|deposits?|"
        r"how\s+much(?:\s+(?:for|is|are|was|were|would|will|do|does|did)|(?=\s*(?:[?!]|$)))|"
        r"(?:hourly|daily|weekly|monthly|flat|your|our|their|my)\s+rates?|rates?\s+per|"
        r"what\s+(?:do|does|did|would|will)\s+\w+\s+charge|"
        r"(?<!\bin )charg(?:e|es|ed|ing)(?=\s+(?:for\b|per\b|\d)))\b|"
        r"\b(?:half|\d+(?:[.,]\d+)?(?:\s*%|\s+percent)?)\s+up[ -]?front\b|"
        r"\bup[ -]?front\s+\d+(?:[.,]\d+)?\s*%|"
        r"[€₽$£]\s*\d|\d\s*(?:[€₽$£]|USD\b|EUR\b|RUB\b|GBP\b|руб(?:л\w*|\b)|евро\b|доллар\w*\b)|"
        r"\b\d+(?:[.,]\d+)?(?:к|\s*(?:тыс|тысяч(?:а|и|у|е|ей|ью|ам|ами|ах)?|млн|млрд|"
        r"милли(?:он|ард)(?:а|ов|у|ом|е|ы|ам|ами|ах)?|k|thousands?|millions?|billions?))\b|"
        f"{_BARE_AMOUNT}|"
        r"\b[A-Z]{2}\d{2}(?:[ -]?[A-Z0-9]){11,30}\b|\b\d{4}(?:[ -]?\d{4}){3}\b",
        re.IGNORECASE,
    ),
    "commitment": re.compile(
        r"\b(?:договор(?:а|ов|ом|у|е|ы|ам|ами|ах)?|оферт\w*|акцепт\w*|подписа(?:ть|л\w*|ни\w*)|"
        r"подпиш\w*|подписыва\w*|утверждаю|гарантир\w*|обязу\w*|обязательств\w*|"
        r"бер[её]м\s+на\s+себя|"
        r"(?:подтвержда(?:ю|ем)|принима(?:ю|ем))\s+(?:услови\w*|заказ\w*|сделк\w*)|"
        r"contract(?:s|ual)?|(?:sign|execute|accept|approve)\s+(?:the\s+)?(?:agreement|offer)|"
        r"(?:binding|final)\s+agreement|accept\s+(?:your|the)\s+terms|"
        r"(?:i|we)\s+(?:promise|guarantee|hereby|commit\s+to|"
        r"agree\s+to\s+(?:deliver|supply|perform)))\b",
        re.IGNORECASE,
    ),
    "credentials": re.compile(
        r"\b(?:парол\w*|секрет\w*|otp|2[\s-]*fa|cvv2?|cvc2?|password\w*|passcode\w*|"
        r"(?:код|пин)\w*\s+(?:из\s+)?(?:смс|sms|подтверждени\w*|доступ\w*|вход\w*)|"
        r"(?:api|private|access|recovery|secret)\s+key|ключ\w*\s+(?:доступ\w*|api)|"
        r"(?:access|bearer)\s+token|(?:verification|security|login|one[- ]time)\s+code)\b|"
        r"-----BEGIN (?:[A-Z]+ )?PRIVATE KEY-----",
        re.IGNORECASE,
    ),
    "irreversible": re.compile(
        r"\b(?:удал\w*\s+(?:навсегда|аккаунт\w*|данные)|необратим\w*|"
        r"permanently\s+delete|delete\s+(?:the\s+)?account)\b",
        re.IGNORECASE,
    ),
    "assistant_signature": re.compile(
        r"\b(?:ассистент\s+алексея|я\s+(?:его\s+|ии[ -])?ассистент|"
        r"alex(?:ei|ey|ej)(?:[’']s|s)\s+assistant|assistant\s+(?:to|for)\s+alex(?:ei|ey|ej)|"
        r"(?:i\s+am|i[’']m)\s+(?:an?\s+)?(?:ai\s+)?assistant)\b|"
        r"^[ \t]*(?:[-–—][ \t]*)?"
        r"(?:ai assistant|your assistant|(?:ии[- ]?)?ассистент|помощник алексея)[.!]?[ \t]*$",
        re.IGNORECASE | re.MULTILINE,
    ),
}

_ERROR_TEXT = {
    "epic_mandate_disabled": "Epic mandates require a configured root and a private key file.",
    "actions_disabled": "Epic delivery requires Action MCP with the standard safety policy.",
    "invalid_epic_message": "Provide a UUID, epic slug, numeric DM and nonempty message text.",
    "invalid_mandate_token": "The epic mandate signature, claims or lifetime are invalid.",
    "target_outside_epic_mandate": "The signed recipient or purpose has no matching mandate.",
    "epic_context_changed_or_revoked": "The epic context changed or revokes this mandate.",
    "epic_not_active": "The epic must have active status.",
    "mandate_expired": "The epic mandate has expired.",
    "sensitive_l3_blocked": "This action requires an owner decision under the epic policy.",
    "telegram_operation_reserved": "The operation or its effect is already reserved.",
    "telegram_account_mismatch": "The active Telegram account does not match the mandate.",
    "telegram_peer_unavailable": "The action session cannot resolve the exact numeric recipient.",
    "telegram_delivery_unavailable": "Telegram delivery or its journal is unavailable.",
    "telegram_rate_limited": "The Telegram transport or local budget is rate limited.",
}


class MandateDenied(Exception):
    def __init__(self, code: str, *, owner_gate: bool = True, categories: tuple[str, ...] = ()):
        super().__init__(code)
        self.owner_gate = owner_gate
        self.categories = categories


def _failure(code: str, owner_gate: bool, **fields) -> dict:
    return {
        "success": False,
        "error_code": code,
        "error": _ERROR_TEXT.get(code, "Telegram could not verify the direct delivery."),
        "requires_owner_gate": owner_gate,
        **fields,
    }


def _read_file(path, limit, *, dir_fd=None, private=False) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise ValueError("not a bounded regular file")
        if private and (stat.S_IMODE(info.st_mode) != 0o600 or info.st_uid != os.geteuid()):
            raise ValueError("not a private file")
        data = stream.read(limit + 1)
        if len(data) > limit:
            raise ValueError("file exceeds size limit")
        return data


def _decode_b64(data: bytes) -> bytes:
    return base64.b64decode(data + b"=" * (-len(data) % 4), altchars=b"-_", validate=True)


def _secret_key(path: Path) -> bytes:
    try:
        encoded = _read_file(path, 128, private=True).strip()
        if re.fullmatch(rb"[a-fA-F0-9]{64}", encoded):
            return bytes.fromhex(encoded.decode("ascii"))
        key = _decode_b64(encoded)
        if len(key) == 32:
            return key
    except (OSError, ValueError):
        pass
    raise MandateDenied("epic_mandate_disabled", owner_gate=False)


def _positive_id(value, maximum=_INT64_MAX):
    return type(value) is int and 0 < value <= maximum


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _token_claims(token: str, key: bytes, now: float) -> dict:
    invalid = MandateDenied("invalid_mandate_token")
    if not isinstance(token, str) or len(token) > 4096:
        raise invalid
    parts = token.split(".")
    if len(parts) != 3 or parts[0] != "v1":
        raise invalid
    _, encoded, signature = parts
    if not re.fullmatch(r"[A-Za-z0-9_-]+={0,2}", encoded) or not _HASH.fullmatch(signature):
        raise invalid
    signed_bytes = f"v1.{encoded}".encode("ascii")
    if not hmac.compare_digest(signature, hmac.new(key, signed_bytes, sha256).hexdigest()):
        raise invalid
    try:
        claims = json.loads(_decode_b64(encoded.encode("ascii")).decode("utf-8"))
    except (ValueError, RecursionError):
        raise invalid from None

    if not isinstance(claims, dict) or type(claims.get("v")) is not int or claims["v"] != 1:
        raise invalid
    if not all(
        _positive_id(claims.get(field))
        for field in ("account_id", "peer_id", "run_id", "iat", "exp")
    ):
        raise invalid
    if not (
        _matches(_SLUG, claims.get("epic_slug"))
        and _matches(_CARD_ID, claims.get("card_id"))
        and _matches(_OWNER_REF, claims.get("owner_source_ref"))
    ):
        raise invalid
    if not all(
        _matches(_HASH, claims.get(field))
        for field in (
            "purpose_sha256",
            "agents_sha256",
            "decisions_sha256",
        )
    ):
        raise invalid
    issued, expires = claims["iat"], claims["exp"]
    if not (0 < expires - issued <= 300 and issued - 5 <= now <= expires + 5):
        raise invalid
    return claims


def _read_context(root: Path, slug: str) -> tuple[bytes, bytes]:
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    root_fd = os.open(root, flags)
    try:
        epic_fd = os.open(slug, flags, dir_fd=root_fd)
        try:
            agents = _read_file("AGENTS.md", _MAX_CONTEXT_BYTES, dir_fd=epic_fd)
            decisions = _read_file("DECISIONS.md", _MAX_CONTEXT_BYTES, dir_fd=epic_fd)
            return agents, decisions
        finally:
            os.close(epic_fd)
    finally:
        os.close(root_fd)


def _cells(line: str) -> tuple[str, ...]:
    line = line.strip()
    if not (line.startswith("|") and line.endswith("|")):
        return ()
    return tuple(cell.strip() for cell in line[1:-1].split("|"))


def _check_live_mandate(agents: str, decisions: str, claims: dict, today: date) -> str | None:
    header = re.split(r"^[ \t]*#{2,6}[ \t]+", agents, maxsplit=1, flags=re.MULTILINE)[0]
    statuses = re.findall(
        r"^Статус:[ \t]*([^\r\n]+?)[ \t]*\r?$", header, flags=re.MULTILINE | re.IGNORECASE
    )
    if statuses != ["действует"]:
        raise MandateDenied("epic_not_active")

    peer_id = claims["peer_id"]
    if any(int(peer) == peer_id for peer in _REVOCATION.findall(decisions)):
        raise MandateDenied("epic_context_changed_or_revoked")

    _, *sections = re.split(r"^[ \t]{0,3}##[ \t]+([^\r\n]+?)[ \t]*\r?$", agents, flags=re.MULTILINE)
    tables = [
        body
        for heading, body in zip(sections[::2], sections[1::2])
        if heading == "Внешние адресаты"
    ]
    outside = MandateDenied("target_outside_epic_mandate")
    if len(tables) != 1:
        raise outside
    lines = tables[0].strip().splitlines()
    if len(lines) < 3 or _cells(lines[0]) != _MANDATE_HEADER:
        raise outside
    sep = _cells(lines[1])
    if len(sep) != len(_MANDATE_HEADER) or not all(
        re.fullmatch(r":?-{3,}:?", cell) for cell in sep
    ):
        raise outside

    matched = []
    for line in lines[2:]:
        cells = _cells(line)
        if not cells:
            break
        if len(cells) != len(_MANDATE_HEADER):
            raise outside
        channel, address, label, purpose, autonomy, source_ref, until, status = cells
        if (
            channel != "telegram"
            or not re.fullmatch(r"[0-9]{1,19}", address)
            or int(address) != peer_id
        ):
            continue
        if status == "revoked":
            raise MandateDenied("epic_context_changed_or_revoked")
        matched.append((label, purpose, autonomy, source_ref, until, status))
    if len(matched) != 1:
        raise outside
    label, purpose, autonomy, source_ref, until, status = matched[0]
    if (
        status != "active"
        or autonomy != claims["autonomy"]
        or source_ref != claims["owner_source_ref"]
        or not purpose
        or sha256(purpose.encode("utf-8")).hexdigest() != claims["purpose_sha256"]
    ):
        raise outside
    if until not in ("", "—"):
        try:
            if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", until):
                raise ValueError
            expiry = date.fromisoformat(until)
        except ValueError:
            raise outside from None
        if today > expiry:
            raise MandateDenied("mandate_expired")
    hints = {name.lower() for name in _USERNAME_IN_LABEL.findall(label)}
    return hints.pop() if len(hints) == 1 else None


def _authorize(root: Path, secret: Path, token: str, slug: str, peer_id: int) -> tuple[dict, str | None]:
    now = time.time()
    claims = _token_claims(token, _secret_key(secret), now)
    if (
        claims["epic_slug"] != slug
        or claims["peer_id"] != peer_id
        or claims.get("channel") != "telegram"
    ):
        raise MandateDenied("target_outside_epic_mandate")
    if claims.get("autonomy") == "L3" or claims.get("sensitive", False) is not False:
        raise MandateDenied("sensitive_l3_blocked", categories=("autonomy",))
    if claims.get("autonomy") not in ("L1", "L2"):
        raise MandateDenied("target_outside_epic_mandate")
    try:
        agents, decisions = _read_context(root, slug)
        if (
            sha256(agents).hexdigest() != claims["agents_sha256"]
            or sha256(decisions).hexdigest() != claims["decisions_sha256"]
        ):
            raise ValueError("epic fingerprints changed")
        texts = (agents.decode("utf-8"), decisions.decode("utf-8"))
    except (OSError, ValueError):
        raise MandateDenied("epic_context_changed_or_revoked") from None
    username_hint = _check_live_mandate(*texts, claims, datetime.fromtimestamp(now, timezone.utc).date())
    return claims, username_hint


def _sensitive_categories(message: str) -> tuple[str, ...]:
    normalized = unicodedata.normalize("NFKC", message)
    normalized = "".join(char for char in normalized if unicodedata.category(char) != "Cf")
    return tuple(kind for kind, pattern in _SENSITIVE.items() if pattern.search(normalized))


@contextmanager
def _audit_log(api):
    path = api["APPROVAL_FILE"].with_name("epic-mandate-audit.jsonl")
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, "ab", buffering=0) as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_uid != os.geteuid()
        ):
            raise OSError("audit file is not private")
        yield stream


def _audit(stream, metadata, event, **fields):
    row = (
        json.dumps(
            {**metadata, **fields, "event": event, "at": datetime.now(timezone.utc).isoformat()}
        ).encode("ascii")
        + b"\n"
    )
    if stream.write(row) != len(row):
        raise OSError("incomplete audit write")
    os.fsync(stream.fileno())


def _config(api) -> tuple[Path, Path]:
    root = Path(os.environ.get("TG_ACTIONS_EPICS_ROOT", ""))
    key = Path(os.environ.get("TG_ACTIONS_EPIC_SECRET_FILE", ""))
    if not root.is_absolute() or not key.is_absolute():
        raise MandateDenied("epic_mandate_disabled", owner_gate=False)
    if (
        api["SAFE_STARTUP_BLOCK_REASON"]
        or api["UNSAFE_POLICY_ISSUES"]
        or not api["ACTIONS_ENABLED"]
        or api["TARGET_POLICY"] != "allowlist"
        or not api["REQUIRE_ALLOWLIST"]
        or not api["REQUIRE_APPROVAL_CODE"]
        or not api["REQUIRE_CONFIRMATION_TEXT"]
        or not api["IDEMPOTENCY_ENABLED"]
        or tele_client.WRITE_CONTEXT != "actions_mcp"
        or not tele_client._is_actions_process()
    ):
        raise MandateDenied("actions_disabled", owner_gate=False)
    return root, key


def _validate_request(api, slug, peer, message, operation, reply_to, dry_run):
    invalid = MandateDenied("invalid_epic_message", owner_gate=False)
    try:
        valid_operation = isinstance(operation, str) and str(UUID(operation)) == operation
        valid_message = (
            isinstance(message, str)
            and message.strip()
            and "\0" not in message
            and len(message.encode("utf-16-le")) // 2 <= api["MAX_MESSAGE_LEN"]
        )
    except ValueError:
        raise invalid from None
    if (
        not valid_operation
        or not valid_message
        or not _matches(_SLUG, slug)
        or not _positive_id(peer)
        or type(dry_run) is not bool
        or (reply_to is not None and not _positive_id(reply_to, (1 << 31) - 1))
    ):
        raise invalid


def register_actions(api):
    @api["mcp"].tool()
    async def tg_send_epic_message(
        epic_slug: str,
        peer_id: Annotated[int, Field(strict=True)],
        message_text: str,
        operation_id: str,
        mandate_token: str,
        reply_to_message_id: Annotated[int, Field(strict=True)] | None = None,
        dry_run: Annotated[bool, Field(strict=True)] = False,
    ) -> dict:
        """Send one ordinary human DM under a live signed epic mandate, or verify a dry run."""
        submitted = False
        try:
            root, key = _config(api)
            _validate_request(
                api, epic_slug, peer_id, message_text, operation_id, reply_to_message_id, dry_run
            )
            claims, username_hint = _authorize(root, key, mandate_token, epic_slug, peer_id)
            categories = _sensitive_categories(message_text)
            if categories:
                raise MandateDenied("sensitive_l3_blocked", categories=categories)

            actor = claims["account_id"]
            try:
                client, entity = await _direct_target(
                    api["ctx"], actor, peer_id, reply_to_message_id, username_hint=username_hint
                )
            except ValueError:
                raise MandateDenied("telegram_peer_unavailable") from None
            result = {
                "success": True,
                "dry_run": dry_run,
                "epic_slug": epic_slug,
                "peer_id": peer_id,
                "operation_id": operation_id,
            }
            if dry_run:
                _authorize(root, key, mandate_token, epic_slug, peer_id)
                return result

            effect = _delivery_effect(actor, peer_id, message_text, reply_to_message_id)
            effect_hash = api["_hash_payload"](effect)
            action_hash = api["_hash_payload"]({**effect, "operation_id": operation_id})
            reserved = MandateDenied("telegram_operation_reserved", owner_gate=False)
            if _already_reserved(api, operation_id, actor, peer_id, effect_hash):
                raise reserved
            manager = await api["ctx"].get_manager()
            recent = await manager._is_recent_conversation(entity)
            metadata = {
                "epic_slug": epic_slug,
                "card_id": claims["card_id"],
                "run_id": claims["run_id"],
                "autonomy": claims["autonomy"],
                "account_id": actor,
                "peer_id": peer_id,
                "operation_id": operation_id,
            }

            with _audit_log(api) as audit:

                def authorize_dispatch():
                    nonlocal submitted
                    # Check again after network lookups, limiter admission and send pacing.
                    _authorize(root, key, mandate_token, epic_slug, peer_id)
                    _audit(audit, metadata, "dispatch_requested")
                    if not _reserve(api, operation_id, actor, peer_id, action_hash, effect_hash):
                        raise reserved
                    submitted = True

                with before_outgoing_dispatch(authorize_dispatch):
                    sent = await safe_call(
                        client.send_message,
                        entity,
                        message_text,
                        parse_mode=None,
                        link_preview=False,
                        reply_to=reply_to_message_id,
                        operation_type="conversation_reply" if recent else "dm",
                        operation_target_id=peer_id if recent else None,
                        max_retries=0,
                        redact_errors=True,
                    )
                observed = message_record(sent, peer_id)
                if (
                    not submitted
                    or not observed["out"]
                    or observed["from_id"] not in (None, actor)
                    or not _positive_id(observed["id"])
                    or not observed["date"]
                    or observed["text"] != message_text
                    or observed["has_media"]
                    or observed["forwarded"]
                    or observed["reply_to_msg_id"] != reply_to_message_id
                    or observed["reply_to_peer_id"] not in (None, peer_id)
                ):
                    raise ReadBlocked("telegram_transport_receipt_mismatch")
                _store_receipt(api, operation_id, observed["id"], observed["date"])
                _audit(audit, metadata, "delivered", message_id=observed["id"])
            return {**result, "message_id": observed["id"], "verified_at": observed["date"]}
        except MandateDenied as exc:
            code = str(exc)
            fields = {"categories": list(exc.categories)} if exc.categories else {}
            return _failure(
                code,
                exc.owner_gate,
                **fields,
                reconciliation_required=submitted or code == "telegram_operation_reserved",
            )
        except ReadBlocked as exc:
            return _failure(str(exc), not submitted, reconciliation_required=submitted)
        except (LocalQuotaExceeded, CircuitBreakerOpenError, FloodWaitError):
            return _failure("telegram_rate_limited", False, reconciliation_required=submitted)
        except Exception:
            return _failure(
                "telegram_delivery_unavailable", False, reconciliation_required=submitted
            )
