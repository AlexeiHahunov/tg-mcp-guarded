from datetime import datetime, timezone
from hashlib import sha256
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from telethon.errors import FloodWaitError
from telethon.tl.types import Message, PeerUser, User

from mcp_deal_delivery import register_actions
from mcp_deal_pages import _guarded, dialogs_page, history_page, messages_by_id

NOW = datetime(2026, 12, 3, 10, tzinfo=timezone.utc)
ACTOR = 100
PEER = 101


class ToolRegistry:
    def __init__(self):
        self.tools = {}

    def tool(self, **_):
        def register(fn):
            self.tools[fn.__name__] = fn
            return fn
        return register


def _message(mid, *, peer=PEER, actor=ACTOR, text="test"):
    return Message(id=mid, peer_id=PeerUser(peer), from_id=PeerUser(actor),
                   date=NOW, message=text, out=actor == ACTOR)


def _context():
    client = AsyncMock()
    client.get_me.return_value = User(ACTOR, is_self=True)
    client.get_entity.side_effect = lambda peer: User(peer)
    client.get_input_entity.side_effect = lambda peer: PeerUser(peer)
    client.return_value = SimpleNamespace(full_user=SimpleNamespace(id=PEER))
    manager = SimpleNamespace(client=client, _is_recent_conversation=AsyncMock(return_value=True))
    return SimpleNamespace(get_manager=AsyncMock(return_value=manager)), client


@pytest.mark.asyncio
async def test_dialog_pages_keep_archived_pinned_and_nonmatching_page_coverage():
    ctx, client = _context()
    client.return_value = SimpleNamespace(dialogs=[SimpleNamespace(peer=PeerUser(55), pinned=True, top_message=5)],
                                          users=[User(55)], chats=[], messages=[_message(5, peer=55)])
    def dialog(uid, mid, **flags):
        return SimpleNamespace(entity=User(uid, **flags), id=uid, message=_message(mid, peer=uid))
    first = [dialog(2, 20, bot=True), dialog(3, 18, is_self=True), dialog(4, 17)]
    second = [dialog(4, 17), dialog(5, 16)]
    client.get_dialogs.side_effect = [first, second]
    page = await dialogs_page(ctx, ACTOR, 1, None, 2)
    assert [row['kind'] for row in page['dialogs']] == ['excluded', 'excluded']
    assert [row['peer_id'] for row in page['pinned']] == [55]
    assert page['next_cursor'] == [ACTOR, 1, 3, 18, NOW.isoformat()]
    page = await dialogs_page(ctx, ACTOR, 1, page['next_cursor'], 2)
    assert [row['peer_id'] for row in page['dialogs']] == [4, 5]
    assert page['next_cursor'] is None and not page['pinned']
    assert client.get_dialogs.await_args.kwargs['offset_id'] == 18
    assert client.get_dialogs.await_args.kwargs['folder'] == 1
    assert client.get_dialogs.await_args.kwargs['ignore_pinned'] is True
    assert client.await_count == 1
    bad = await _guarded(dialogs_page, ctx, ACTOR, 0, [ACTOR, 1, 3, 18, NOW.isoformat()], 2)
    assert bad == {'success': False, 'error_code': 'invalid_dialog_cursor'}


@pytest.mark.asyncio
async def test_history_exact_revisions_distinguish_no_visibility_from_error():
    ctx, client = _context()
    client.get_messages.side_effect = [[_message(9), _message(8), _message(7)],
                                       [_message(7), None],
                                       FloodWaitError(request=None, capture=29)]
    page = await history_page(ctx, ACTOR, PEER, 0, 2)
    assert [row['id'] for row in page['messages']] == [9, 8]
    assert page['next_cursor'] == 8
    exact = await messages_by_id(ctx, ACTOR, PEER, [7, 6])
    assert [row['status'] for row in exact['messages']] == ['visible', 'not_visible']
    blocked = await _guarded(history_page, ctx, ACTOR, PEER, 8, 2)
    assert blocked == {'success': False, 'error_code': 'telegram_flood_wait', 'retry_after_sec': 29}
    client.get_messages.side_effect = None
    client.get_messages.return_value = [_message(7, peer=102)]
    blocked = await _guarded(messages_by_id, ctx, ACTOR, PEER, [7])
    assert blocked == {'success': False, 'error_code': 'telegram_message_peer_mismatch'}


def _registered(tmp_path, ctx):
    registry, pending = ToolRegistry(), {}
    def approval(*, action_hash, dry_run, approval_code):
        if dry_run:
            value = str(uuid4())
            pending[value] = action_hash
            return True, None, {'approval_code': value}
        allowed = pending.get(approval_code) == action_hash
        if allowed:
            pending.pop(approval_code)
        return allowed, None, None
    api = {'mcp': registry, 'ctx': ctx,
           '_check_action_preconditions': lambda target, **kw: (
               target == str(PEER) and (kw['dry_run'] or kw['confirm'] and kw['confirmation_text'] == 'confirmed'),
               'not allowed'),
           '_blocked': lambda reason: {'success': False, 'error': reason},
           '_hash_payload': lambda payload: sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest(),
           '_approval_gate': approval, 'MAX_FILE_MB': 20, 'MAX_MESSAGE_LEN': 4096,
           'IDEMPOTENCY_WINDOW_SEC': 86400, 'CONFIRMATION_PHRASE': 'confirmed',
           'APPROVAL_FILE': tmp_path / 'approvals.json'}
    register_actions(api)
    return registry.tools, api


@pytest.mark.asyncio
@pytest.mark.parametrize("unsigned", [False, True])
async def test_direct_delivery_uses_exact_approval_and_persisted_receipt(tmp_path, unsigned):
    ctx, client = _context()
    client.send_message.return_value = _message(12, text='**literal**')
    if unsigned:
        client.send_message.return_value.from_id = None
    tools, api = _registered(tmp_path, ctx)
    send = tools['tg_send_deal_direct_message']
    request = dict(expected_account_id=ACTOR, peer_id=PEER, operation_id=str(uuid4()), text='**literal**')
    preview = await send(**request)
    assert preview['success'] and preview['dry_run']
    client.send_message.assert_not_awaited()
    gates = dict(dry_run=False, confirm=True, confirmation_text='confirmed', approval_code=preview['approval_code'])
    assert not (await send(**{**request, 'text': 'changed'}, **gates))['success']
    assert not (await send(**{**request, 'expected_account_id': 9}, **gates))['success']
    applied = await send(**request, **gates)
    assert applied['success'] and applied['message_id'] == 12
    assert applied['action_hash'] == preview['action_hash']
    assert client.send_message.await_args.kwargs['parse_mode'] is None
    tools, _ = _registered(tmp_path, ctx)
    assert (await tools['tg_get_deal_delivery'](**{k: v for k, v in request.items() if k != 'text'}))['receipt']['message_id'] == 12
    assert not (await tools['tg_send_deal_direct_message'](**request))['success']
    client.send_message.assert_awaited_once()
    assert (tmp_path / 'deal-deliveries.sqlite3').stat().st_mode & 0o777 == 0o600


@pytest.mark.asyncio
async def test_unknown_rpc_outcome_is_not_retried_with_another_operation(tmp_path):
    ctx, client = _context()
    tools, _ = _registered(tmp_path, ctx)
    send = tools['tg_send_deal_direct_message']
    request = dict(expected_account_id=ACTOR, peer_id=PEER, operation_id=str(uuid4()), text='test')
    client.send_message.side_effect = TimeoutError
    for i in range(2):
        if i:
            request['operation_id'] = str(uuid4())
        preview = await send(**request)
        if i:
            assert not preview['success'] and preview['reconciliation_required']
        else:
            result = await send(**request, dry_run=False, confirm=True,
                                confirmation_text='confirmed', approval_code=preview['approval_code'])
            assert not result['success'] and result['reconciliation_required']
    client.send_message.assert_awaited_once()


@pytest.mark.asyncio
async def test_exact_file_digest_rechecked_and_bytes_are_private(tmp_path, monkeypatch):
    ctx, client = _context()
    tools, _ = _registered(tmp_path, ctx)
    send = tools['tg_send_deal_direct_message']
    root = tmp_path / 'files'
    root.mkdir(mode=0o700)
    path = root / 'transcript.txt'
    path.write_bytes(b'original')
    path.chmod(0o600)
    monkeypatch.setenv('TG_ACTIONS_DEAL_FILE_ROOT', str(root))
    request = dict(expected_account_id=ACTOR, peer_id=PEER, operation_id=str(uuid4()),
                   file_path=str(path), file_sha256=sha256(b'original').hexdigest())
    preview = await send(**request)
    assert preview['success']
    path.write_bytes(b'modified')
    rejected = await send(**request, dry_run=False, confirm=True,
                          confirmation_text='confirmed', approval_code=preview['approval_code'])
    assert rejected['error_code'] == 'telegram_file_digest_mismatch'
    client.send_file.assert_not_awaited()
    path.unlink()
    other = tmp_path / 'outside.txt'
    other.write_bytes(b'original')
    other.chmod(0o600)
    path.symlink_to(other)
    assert (await send(**request))['error_code'] == 'telegram_private_file_spool_required'
    client.send_file.assert_not_awaited()


@pytest.mark.asyncio
async def test_guarded_document_delivery_and_exact_digest_readback(tmp_path, monkeypatch):
    from telethon.tl.types import Document, MessageMediaDocument
    from mcp_deal_pages import document_digest

    ctx, client = _context()
    root = tmp_path / 'files'
    root.mkdir(mode=0o700)
    body = b'test transcript body'
    path = root / 'transcript.txt'
    path.write_bytes(body)
    path.chmod(0o600)
    monkeypatch.setenv('TG_ACTIONS_DEAL_FILE_ROOT', str(root))
    document = Document(id=555, access_hash=0, file_reference=b'', date=NOW,
                        mime_type='text/plain', size=len(body), dc_id=1, attributes=[])
    sent = _message(12, text='here')
    sent.media = MessageMediaDocument(document=document)
    client.send_file.return_value = sent
    client.get_messages.return_value = sent
    client.download_media.return_value = body
    tools, _ = _registered(tmp_path, ctx)
    send = tools['tg_send_deal_direct_message']
    checksum = sha256(body).hexdigest()
    arguments = dict(expected_account_id=ACTOR, peer_id=PEER, operation_id=str(uuid4()),
                     text='here', file_path=str(path), file_sha256=checksum)
    preview = await send(**arguments)
    assert preview['success']
    result = await send(**arguments, dry_run=False, confirm=True,
                        confirmation_text='confirmed', approval_code=preview['approval_code'])
    assert result['success'] and result['message_id'] == 12
    assert client.send_file.await_args.args[1].getvalue() == body
    assert client.send_file.await_args.kwargs['force_document'] is True
    proof = await document_digest(ctx, ACTOR, PEER, 12, len(body))
    assert proof['sha256'] == checksum and proof['size'] == len(body)
    client.send_file.assert_awaited_once()
