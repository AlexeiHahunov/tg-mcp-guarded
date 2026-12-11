"""Exercise the MCP contract and guarded dispatch without a Telegram session."""

import asyncio
import base64
import hmac
import json
import sqlite3
from datetime import datetime, timezone
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from telethon.tl.functions.messages import SendMessageRequest
from telethon.tl.types import (
    InputPeerUser,
    InputReplyToMessage,
    Message,
    MessageReplyHeader,
    PeerUser,
    User,
)

import mcp_epic_mandate as mandates
import mcp_server_actions as actions
from tganalytics.infra import limiter, send_pacing, tele_client

ACTOR, PEER, ALLOWLISTED = 100, 101, 102
SLUG = "fixture-epic"
KEY = b"\x05" * 32
NOW = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)
PURPOSE = "Согласовать детали и время созвона"
SOURCE = "tg:-1001234567890:42"
ORDINARY = "привет! удобно обсудить детали завтра в 11:30?"


def _agents(
    *, status="действует", recipient=PEER, expiry="—", mandate_status="active", source=SOURCE
):
    return (
        f"# Тестовый эпик\n\nСтатус: {status}\n\n"
        "## Внешние адресаты\n\n"
        "| Канал | Адрес (ID) | Имя / роль | Цель переписки | Уровень |"
        " Источник согласия | Действует до | Статус |\n"
        "| --- | --- | --- | --- | --- | --- | --- | --- |\n"
        f"| telegram | {recipient} | Синтетический адресат | {PURPOSE} | L2 |"
        f" {source} | {expiry} | {mandate_status} |\n"
    )


class Gateway:
    def __init__(self, path):
        self.root = path / "epics"
        self.directory = self.root / SLUG
        self.directory.mkdir(parents=True)
        self.agents = self.directory / "AGENTS.md"
        self.decisions = self.directory / "DECISIONS.md"
        self.agents.write_text(_agents(), encoding="utf-8")
        self.decisions.write_text("# Решения\n", encoding="utf-8")
        self.key = path / "key"
        self.key.write_text(KEY.hex() + "\n", encoding="ascii")
        self.key.chmod(0o600)
        self.journal = path / "deal-deliveries.sqlite3"
        self.audit = path / "epic-mandate-audit.jsonl"
        self.client = AsyncMock()
        self.client.get_me.return_value = User(ACTOR, is_self=True)
        self.client.get_entity.side_effect = lambda peer: User(peer)
        self.client.return_value = SimpleNamespace(full_user=SimpleNamespace(id=PEER))
        self.manager = SimpleNamespace(
            client=self.client, _is_recent_conversation=AsyncMock(return_value=False)
        )
        self.ctx = SimpleNamespace(get_manager=AsyncMock(return_value=self.manager))
        self.transport = AsyncMock(side_effect=self.receipt)
        self.operation = str(uuid4())

    @staticmethod
    async def receipt(sender, request, **kwargs):
        reply = getattr(request.reply_to, "reply_to_msg_id", None)
        return Message(
            id=700,
            peer_id=PeerUser(request.peer.user_id),
            from_id=PeerUser(ACTOR),
            date=NOW,
            message=request.message,
            out=True,
            reply_to=MessageReplyHeader(reply_to_msg_id=reply) if reply is not None else None,
        )

    def token(self, *, key=KEY, pad=False, **changes):
        claims = {
            "v": 1,
            "account_id": ACTOR,
            "epic_slug": SLUG,
            "card_id": "t_1234abcd",
            "run_id": 7,
            "channel": "telegram",
            "peer_id": PEER,
            "autonomy": "L2",
            "owner_source_ref": SOURCE,
            "agents_sha256": sha256(self.agents.read_bytes()).hexdigest(),
            "decisions_sha256": sha256(self.decisions.read_bytes()).hexdigest(),
            "purpose_sha256": sha256(PURPOSE.encode("utf-8")).hexdigest(),
            "iat": int(NOW.timestamp()),
            "exp": int(NOW.timestamp()) + 120,
        }
        claims.update(changes)
        secret_input = json.dumps(claims, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        encoded = base64.urlsafe_b64encode(secret_input.encode("utf-8"))
        signed = b"v1." + (encoded if pad else encoded.rstrip(b"="))
        return signed.decode("ascii") + "." + hmac.new(key, signed, sha256).hexdigest()

    async def call(self, tool, **fields):
        result = await actions.mcp.call_tool(tool, fields)
        if isinstance(result, tuple):
            return result[1]
        return json.loads(result[0].text)

    async def send(self, **fields):
        arguments = {
            "epic_slug": SLUG,
            "peer_id": PEER,
            "operation_id": self.operation,
            "message_text": ORDINARY,
            **fields,
        }
        if "mandate_token" not in arguments:
            arguments["mandate_token"] = self.token()
        return await self.call("tg_send_epic_message", **arguments)


@pytest.fixture
def gateway(tmp_path, monkeypatch):
    site = Gateway(tmp_path)
    monkeypatch.setenv("TG_ACTIONS_EPICS_ROOT", str(site.root))
    monkeypatch.setenv("TG_ACTIONS_EPIC_SECRET_FILE", str(site.key))
    monkeypatch.setenv("TG_SEND_MIN_INTERVAL_SEC", "0")
    monkeypatch.setenv("TG_SEND_PACING_DIR", str(tmp_path / "pacing"))
    monkeypatch.setattr(mandates, "time", SimpleNamespace(time=NOW.timestamp))
    policy = {
        "SAFE_STARTUP_BLOCK_REASON": None,
        "UNSAFE_POLICY_ISSUES": [],
        "ACTIONS_ENABLED": True,
        "TARGET_POLICY": "allowlist",
        "ALLOWED_TARGETS": {str(ALLOWLISTED)},
        "REQUIRE_ALLOWLIST": True,
        "REQUIRE_APPROVAL_CODE": True,
        "REQUIRE_CONFIRMATION_TEXT": True,
        "IDEMPOTENCY_ENABLED": True,
        "APPROVAL_FILE": tmp_path / "approvals.json",
        "IDEMPOTENCY_FILE": tmp_path / "idem.json",
        "CONFIRMATION_PHRASE": "fixture confirmation",
        "MAX_MESSAGE_LEN": 2000,
        "ctx": site.ctx,
    }
    for name, value in policy.items():
        monkeypatch.setattr(actions, name, value)

    monkeypatch.setattr(tele_client, "WRITE_CONTEXT", "actions_mcp")
    monkeypatch.setattr(tele_client, "_is_actions_process", lambda: True)
    monkeypatch.setattr(tele_client, "_is_direct_write_allowed", lambda: True)
    # Exercise the real _call and pacing code, with an in-process transport stub.
    guarded = object.__new__(tele_client.GuardedTelegramClient)

    async def transport(_client, *args, **kwargs):
        return await site.transport(*args, **kwargs)

    async def send_message(entity, message, *, parse_mode, link_preview, reply_to):
        assert parse_mode is None and not link_preview
        request = SendMessageRequest(
            InputPeerUser(entity.id, 0),
            message,
            no_webpage=not link_preview,
            reply_to=InputReplyToMessage(reply_to) if reply_to is not None else None,
        )
        return await guarded._call(None, request)

    monkeypatch.setattr(tele_client.TelegramClient, "_call", transport)
    site.client.send_message.side_effect = send_message
    site.limiter = limiter.RateLimiter(
        rps=100, data_dir=str(tmp_path / "quotas"), global_rps_mode="local"
    )
    monkeypatch.setattr(limiter, "_rate_limiter", site.limiter)
    return site


@pytest.mark.asyncio
async def test_mandated_external_peer_gets_one_verified_receipt(gateway):
    preview = await gateway.send(dry_run=True)
    assert preview["success"] and preview["dry_run"]
    assert str(PEER) not in actions.ALLOWED_TARGETS
    gateway.transport.assert_not_awaited()
    assert not gateway.audit.exists() and not gateway.journal.exists()

    result = await gateway.send()
    assert result == {
        "success": True,
        "dry_run": False,
        "epic_slug": SLUG,
        "peer_id": PEER,
        "operation_id": gateway.operation,
        "message_id": 700,
        "verified_at": NOW.isoformat(),
    }
    with sqlite3.connect(gateway.journal) as journal:
        assert journal.execute("SELECT peer, message_id FROM deliveries").fetchall() == [
            (PEER, 700)
        ]
    assert (
        (gateway.audit.stat().st_mode & 0o777) == (gateway.journal.stat().st_mode & 0o777) == 0o600
    )
    audit = gateway.audit.read_text(encoding="utf-8")
    assert ORDINARY not in audit and gateway.token() not in audit and KEY.hex() not in audit
    assert [json.loads(row)["event"] for row in audit.splitlines()] == [
        "dispatch_requested",
        "delivered",
    ]
    assert gateway.limiter.daily_counters["dm_count"] == 1
    for operation in (gateway.operation, str(uuid4())):
        repeat = await gateway.send(operation_id=operation)
        assert (
            repeat["error_code"] == "telegram_operation_reserved"
            and repeat["reconciliation_required"]
        )
    gateway.transport.assert_awaited_once()


@pytest.mark.asyncio
async def test_recent_reply_uses_exact_quote_and_conversation_budget(gateway):
    gateway.manager._is_recent_conversation.return_value = True
    gateway.client.get_messages.return_value = Message(
        id=55, peer_id=PeerUser(PEER), date=NOW, message="fixture"
    )
    assert (await gateway.send(reply_to_message_id=55))["message_id"] == 700
    gateway.client.get_messages.assert_awaited_once()
    assert gateway.transport.await_args.args[1].reply_to.reply_to_msg_id == 55
    assert gateway.limiter.daily_counters["dm_count"] == 0


@pytest.mark.asyncio
async def test_base64_key_and_inclusive_utc_expiry(gateway):
    gateway.key.write_bytes(base64.b64encode(KEY) + b"\n")
    gateway.agents.write_text(_agents(expiry=NOW.date().isoformat()), encoding="utf-8")
    result = await gateway.send(mandate_token=gateway.token(pad=True), dry_run=True)
    assert result["success"]
    gateway.transport.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["пауза", "закрыт", "черновик"])
async def test_inactive_epic_refuses_even_a_current_signature(gateway, status):
    gateway.agents.write_text(_agents(status=status), encoding="utf-8")
    result = await gateway.send()
    assert result["error_code"] == "epic_not_active" and result["requires_owner_gate"]
    gateway.client.get_me.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["agents", "decisions"])
async def test_either_edited_context_file_invalidates_the_token(gateway, name):
    token = gateway.token()
    file = getattr(gateway, name)
    file.write_bytes(file.read_bytes() + b"\nversion updated\n")
    result = await gateway.send(mandate_token=token)
    assert (
        result["error_code"] == "epic_context_changed_or_revoked" and result["requires_owner_gate"]
    )
    gateway.client.get_me.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options,decision,code",
    [
        ({"recipient": ALLOWLISTED}, "", "target_outside_epic_mandate"),
        ({"expiry": "2026-12-10"}, "", "mandate_expired"),
        ({"expiry": "not-a-date"}, "", "target_outside_epic_mandate"),
        ({"mandate_status": "revoked"}, "", "epic_context_changed_or_revoked"),
        ({}, "- ОТОЗВАТЬ АДРЕСАТА: Telegram:{}\n".format(PEER), "epic_context_changed_or_revoked"),
        ({"source": "bb:owner:changed"}, "", "target_outside_epic_mandate"),
    ],
)
async def test_fresh_signature_still_requires_matching_live_mandate(
    gateway, options, decision, code
):
    gateway.agents.write_text(_agents(**options), encoding="utf-8")
    gateway.decisions.write_text(decision, encoding="utf-8")
    result = await gateway.send()
    assert result["error_code"] == code and result["requires_owner_gate"]
    gateway.client.get_me.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes,code",
    [
        ({"key": b"\x06" * 32}, "invalid_mandate_token"),
        (
            {"exp": int(NOW.timestamp()) - 6, "iat": int(NOW.timestamp()) - 100},
            "invalid_mandate_token",
        ),
        ({"exp": int(NOW.timestamp()) + 301}, "invalid_mandate_token"),
        ({"iat": int(NOW.timestamp()) + 6}, "invalid_mandate_token"),
        ({"run_id": True}, "invalid_mandate_token"),
        ({"owner_source_ref": "bb:owner:"}, "invalid_mandate_token"),
        ({"peer_id": ALLOWLISTED}, "target_outside_epic_mandate"),
        ({"channel": "whatsapp"}, "target_outside_epic_mandate"),
        ({"epic_slug": "other-epic"}, "target_outside_epic_mandate"),
        ({"purpose_sha256": "0" * 64}, "target_outside_epic_mandate"),
        ({"autonomy": "L1"}, "target_outside_epic_mandate"),
        ({"autonomy": "L3"}, "sensitive_l3_blocked"),
        ({"sensitive": True}, "sensitive_l3_blocked"),
    ],
)
async def test_signed_claims_are_scoped_and_short_lived(gateway, changes, code):
    result = await gateway.send(mandate_token=gateway.token(**changes))
    assert result["error_code"] == code and result["requires_owner_gate"]
    gateway.client.get_me.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message,category",
    [
        ("давай переведём деньги", "money"),
        ("the amount is ＄２５０", "money"),
        ("SE35 5000 0000 0549 1000 0003", "money"),
        ("0000 0000 0000 0000", "money"),
        ("какая стоимость обучения?", "money"),
        ("сколько будет стоить обучение?", "money"),
        ("назови цену за группу", "money"),
        ("бюджет на проект 2 млн", "money"),
        ("стоимость 300 тысяч за группу", "money"),
        ("the price is 3k", "money"),
        ("согласовали бюджет?", "money"),
        ("пришли смету для группы", "money"),
        ("обсудим прайс-лист", "money"),
        ("есть варианты без скидок?", "money"),
        ("пришли тарифы на обучение", "money"),
        ("can we discuss pricing?", "money"),
        ("what would it cost per person?", "money"),
        ("what is the budget for the group?", "money"),
        ("please send the quote", "money"),
        ("could you offer a discount?", "money"),
        ("what is the registration fee?", "money"),
        ("предлагаю 300 тыс.", "money"),
        ("предлагаю 300 тысяч за группу", "money"),
        ("предлагаю 2,5 млн", "money"),
        ("предлагаю 2 миллиона", "money"),
        ("готовы обсудить 2 млрд", "money"),
        ("we can do ３．５Ｋ", "money"),
        ("we can do 2 million", "money"),
        # HAH-124 reacceptance matrix.
        ("какой у вас ценник на обучение?", "money"),
        ("пришли, пожалуйста, расценки", "money"),
        ("почём обучение для группы?", "money"),
        ("во сколько обойдётся обучение на 15 человек?", "money"),
        ("сколько берёте за группу?", "money"),
        ("какая сумма за курс?", "money"),
        ("назови сумму, и я согласую", "money"),
        ("какой гонорар у спикера?", "money"),
        ("какая у тебя ставка за час?", "money"),
        ("выставь счёт на компанию", "money"),
        ("пришлю счёт до конца недели", "money"),
        ("150 000 за группу, ок?", "money"),
        ("100к за группу нормально?", "money"),
        ("аванс 50% до старта", "money"),
        ("можно сделать подешевле?", "money"),
        ("это для нас дорого", "money"),
        ("участие платное или бесплатное?", "money"),
        ("how much is the training?", "money"),
        ("what's your rate per day?", "money"),
        ("what do you charge for a group?", "money"),
        ("we can do 5 000 per group", "money"),
        ("50% upfront and the rest after", "money"),
        ("we'd need a deposit first", "money"),
        # Amount formats, normalization and pricing in a logistics message.
        ("предлагаю 15000 за группу", "money"),
        ("предлагаю 15 500,50 за группу", "money"),
        ("150\u202f000 за весь курс", "money"),
        ("we can do 15,000 per group", "money"),
        ("сможем за 150.000?", "money"),
        ("за всю группу 2,5к", "money"),
        ("за группу １００\u200bК", "money"),
        ("сколько вы обычно берете за семинар?", "money"),
        ("это обойдется в 900 на всех", "money"),
        ("пришли, пожалуйста, счёт", "money"),
        ("what do you charge?", "money"),
        ("we charge 600 per session", "money"),
        ("up-front 25%", "money"),
        ("half up front", "money"),
        ("11:30 подходит, курс за 150 000", "money"),
        ("стоимость для группы из 10 000 человек?", "money"),
        ("подпиши договор", "commitment"),
        ("принимаем условия", "commitment"),
        ("we commit to delivering it", "commitment"),
        ("код из смс", "credentials"),
        ("пришли па\u200bро\u200cль", "credentials"),
        ("send the ＯＴＰ", "credentials"),
        ("удалим аккаунт", "irreversible"),
        ("привет!\nассистент алексея", "assistant_signature"),
        ("– Alexei’s Assistant", "assistant_signature"),
    ],
)
async def test_sensitive_phrasing_never_reaches_transport(gateway, message, category):
    result = await gateway.send(message_text=message)
    assert result["error_code"] == "sensitive_l3_blocked" and result["requires_owner_gate"]
    assert category in result["categories"]
    assert message not in json.dumps(result, ensure_ascii=False)
    gateway.client.get_me.assert_not_awaited()
    gateway.transport.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message",
    [
        "встречаемся в центре в 11:30",
        "обсудим ценность программы на встрече",
        "стоит уточнить, сколько мест в аудитории",
        "для мастер-класса нужна сметана и зелень",
        "завтра 3 км пешком до офиса",
        "let's get coffee after a 3 km walk",
        "thanks for the feedback on the costume, see you in room 3",
        # HAH-124 reacceptance matrix.
        "привет! удобно созвониться завтра в 11:00?",
        "напомню про созвон в четверг, всё в силе?",
        "скинь, пожалуйста, презентацию, посмотрю до пятницы",
        "договорились, жду ссылку",
        "спасибо, получил. передам ирине",
        "давай перенесём на 12:00 по амстердаму",
        "hi! does tomorrow 11am CET work for a quick call?",
        "можешь прислать контакт ивана?",
        "отправил приглашение в календарь",
        "по обучению: сколько человек в группе и какие даты удобны?",
        "привет, это алексей. слава сказал, что ты занимаешься обучением",
        "созвон на 30 минут, ссылку пришлю",
        "ок, тогда в понедельник в 11:30",
        "посмотрел твой драфт, есть пара правок",
        "пришли, пожалуйста, на почту ivan@example.com",
        "вот ссылка на док: https://docs.google.com/document/d/abc",
        "встречаемся в офисе на 3 этаже",
        "сможем обсудить план на 2027 год?",
        "в группе будет человек 12-15, все разработчики",
        "программа на 3 дня по 4 часа, подойдёт?",
        "пришлю программу обучения сегодня вечером",
        "кто с вашей стороны будет принимать решение по обучению?",
        "можем начать с пилотной группы в январе",
        "какие темы для команды сейчас самые важные?",
        "давай созвонимся в среду в 11:30 и обсудим формат",
        "спасибо за обратную связь по программе",
        "напомню: ждём список участников до пятницы",
        "отправил ссылку на запись прошлого воркшопа",
        "можно провести офлайн в амстердаме или онлайн",
        "who on your side owns the training decision?",
        "could we schedule a 30-minute intro call next week?",
        "the workshop runs 3 days, 4 hours each",
        "на этот счёт есть мысли?",
        "за счёт чего планируете рост команды?",
        "в сумме выходит 3 дня обучения",
        "дорогой коллега, спасибо за встречу",
        "ставим созвон на четверг в 11:00",
        "в 2027 году планируем вторую волну",
        "how much time do you need to prepare?",
        "what was the success rate of the pilot?",
        "можно в зале на 25 мест",
        "отправил 2 файла: программу и расписание",
        # Number and word forms that also appear in pricing.
        "встречаемся 12.12.2027 в 11:30",
        "встречаемся 2027-01-15 в 11:30",
        "продолжительность 10 000 секунд",
        "встречаемся через 12000 сек",
        "обучение для 15 000 участников",
        "к регистрации готовы 10000 человек",
        "ожидаем 10 000–15 000 человек",
        "see you after the 10000-second recording",
        "we can accommodate 10,000–12,000 people",
        "я отправлю 2 к 11:30",
        "сколько вы берёте участников в группу?",
        "делаем ставку на очный формат",
        "на этом этапе сумма баллов 80",
        "we can discuss the plan upfront",
        "who's in charge of the workshop?",
        "как думаешь, обойдётся без встречи?",
    ],
)
async def test_ordinary_work_message_passes_l3_gate(gateway, message):
    result = await gateway.send(message_text=message)
    assert result["success"] and result["message_id"] == 700
    gateway.transport.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields",
    [
        {"epic_slug": "../other"},
        {"peer_id": -101},
        {"operation_id": "fixture"},
        {"message_text": " "},
        {"message_text": "🙂" * 1001},
        {"reply_to_message_id": 0},
    ],
)
async def test_invalid_request_is_rejected_before_authorization(gateway, fields):
    result = await gateway.send(**fields)
    assert result["error_code"] == "invalid_epic_message"
    gateway.client.get_me.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["agents", "directory", "root", "key"])
async def test_nofollow_rejects_replaced_files_and_epic_directories(gateway, name):
    token = gateway.token()
    original = getattr(gateway, name)
    moved = original.with_name(original.name + ".moved")
    original.rename(moved)
    original.symlink_to(moved, target_is_directory=moved.is_dir())
    result = await gateway.send(mandate_token=token)
    code = "epic_mandate_disabled" if name == "key" else "epic_context_changed_or_revoked"
    assert result["error_code"] == code
    gateway.client.get_me.assert_not_awaited()


@pytest.mark.asyncio
async def test_opt_in_and_safe_action_defaults_are_required(gateway, monkeypatch):
    gateway.key.chmod(0o644)
    assert (await gateway.send())["error_code"] == "epic_mandate_disabled"
    gateway.key.chmod(0o600)
    with monkeypatch.context() as scoped:
        scoped.delenv("TG_ACTIONS_EPIC_SECRET_FILE")
        assert (await gateway.send())["error_code"] == "epic_mandate_disabled"
    monkeypatch.setattr(actions, "SAFE_STARTUP_BLOCK_REASON", "fixture policy block")
    assert (await gateway.send())["error_code"] == "actions_disabled"
    gateway.client.get_me.assert_not_awaited()


@pytest.mark.asyncio
async def test_same_epic_mandate_does_not_authorize_another_account(gateway):
    gateway.client.get_me.return_value = User(ACTOR + 1, is_self=True)
    result = await gateway.send()
    assert result["error_code"] == "telegram_account_mismatch" and result["requires_owner_gate"]
    gateway.client.get_entity.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("resolved_id", [PEER, ALLOWLISTED])
async def test_first_contact_resolves_live_hint_but_keeps_exact_numeric_recipient(gateway, resolved_id):
    hint = "@fixture_person"
    gateway.agents.write_text(
        _agents().replace("Синтетический адресат", f"Синтетический адресат, {hint}"),
        encoding="utf-8",
    )

    def resolve(target):
        if target == hint:
            return User(resolved_id)
        raise ValueError("unknown numeric peer")

    gateway.client.get_entity.side_effect = resolve
    result = await gateway.send()
    assert [call.args[0] for call in gateway.client.get_entity.await_args_list] == [PEER, hint]
    if resolved_id == PEER:
        assert result["message_id"] == 700
        gateway.transport.assert_awaited_once()
    else:
        assert result["error_code"] == "telegram_peer_unavailable"
        assert result["requires_owner_gate"]
        gateway.transport.assert_not_awaited()


@pytest.mark.asyncio
async def test_unresolved_id_and_unguarded_audit_path_stop_delivery(gateway):
    gateway.client.get_entity.side_effect = ValueError("unresolved")
    assert (await gateway.send())["error_code"] == "telegram_peer_unavailable"
    gateway.client.get_entity.side_effect = lambda peer: User(peer)
    gateway.audit.write_text("fixture", encoding="utf-8")
    gateway.audit.chmod(0o644)
    assert (await gateway.send())["error_code"] == "telegram_delivery_unavailable"
    assert gateway.audit.read_text(encoding="utf-8") == "fixture"
    gateway.transport.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("flag", ["blocked", "contact_require_premium", "send_paid_messages_stars"])
async def test_restricted_direct_peer_is_denied(gateway, flag):
    setattr(gateway.client.return_value.full_user, flag, True)
    assert (await gateway.send())["error_code"] == "telegram_direct_send_restricted"
    gateway.transport.assert_not_awaited()


@pytest.mark.asyncio
async def test_circuit_breaker_stops_delivery_before_reservation(gateway, monkeypatch):
    monkeypatch.setattr(
        gateway.limiter,
        "check_circuit_breaker",
        AsyncMock(side_effect=limiter.CircuitBreakerOpenError(120)),
    )
    denied = await gateway.send()
    assert denied["error_code"] == "telegram_rate_limited" and not denied["reconciliation_required"]
    gateway.transport.assert_not_awaited()
    with sqlite3.connect(gateway.journal) as journal:
        assert journal.execute("SELECT count(*) FROM deliveries").fetchone() == (0,)


@pytest.mark.asyncio
async def test_revocation_while_paced_prevents_reservation_and_rpc(gateway, monkeypatch):
    monkeypatch.setenv("TG_SEND_MIN_INTERVAL_SEC", "30")

    async def paced(_self, dispatch):
        gateway.decisions.write_text(
            "Отозвать адресата: telegram:{}\n".format(PEER), encoding="utf-8"
        )
        return await dispatch()

    monkeypatch.setattr(send_pacing.SendPacer, "dispatch", paced)
    result = await gateway.send()
    assert (
        result["error_code"] == "epic_context_changed_or_revoked"
        and not result["reconciliation_required"]
    )
    gateway.transport.assert_not_awaited()
    with sqlite3.connect(gateway.journal) as journal:
        assert journal.execute("SELECT count(*) FROM deliveries").fetchone() == (0,)


@pytest.mark.asyncio
async def test_concurrent_send_and_transport_timeout_preserve_reservation(gateway):
    entered, finish = asyncio.Event(), asyncio.Event()

    async def ambiguous(*_args, **_kwargs):
        entered.set()
        await finish.wait()
        raise TimeoutError(ORDINARY)

    gateway.transport.side_effect = ambiguous
    first = asyncio.create_task(gateway.send())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        repeat = await gateway.send(operation_id=str(uuid4()))
        assert repeat["error_code"] == "telegram_operation_reserved"
    finally:
        finish.set()
        result = await first
    assert (
        result["error_code"] == "telegram_delivery_unavailable"
        and result["reconciliation_required"]
    )
    assert ORDINARY not in json.dumps(result, ensure_ascii=False)
    assert (await gateway.send())["error_code"] == "telegram_operation_reserved"
    gateway.transport.assert_awaited_once()


@pytest.mark.asyncio
async def test_existing_standard_tools_keep_allowlist_confirmation_and_approval(gateway):
    calls = [
        ("tg_send_message", {"group": str(PEER), "message_text": ORDINARY}),
        ("tg_send_file", {"group": str(PEER), "file_path": str(gateway.agents)}),
        (
            "tg_send_deal_direct_message",
            {
                "expected_account_id": ACTOR,
                "peer_id": PEER,
                "operation_id": gateway.operation,
                "text": ORDINARY,
            },
        ),
    ]
    for tool, args in calls:
        result = await gateway.call(tool, **args, dry_run=True)
        assert not result["success"] and "TG_ACTIONS_ALLOWED_GROUPS" in result["error"]
    unconfirmed = await gateway.call(
        "tg_send_message", group=str(ALLOWLISTED), message_text=ORDINARY
    )
    assert not unconfirmed["success"] and "confirm=true" in unconfirmed["error"]
    missing_code = await gateway.call(
        "tg_send_message",
        group=str(ALLOWLISTED),
        message_text=ORDINARY,
        confirm=True,
        confirmation_text=actions.CONFIRMATION_PHRASE,
    )
    assert not missing_code["success"] and "approval_code" in missing_code["error"]
    gateway.transport.assert_not_awaited()
