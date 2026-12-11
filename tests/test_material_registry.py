"""Check the local boundaries around non-idempotent Telegram and BB commands."""

import stat
import time

import pytest

from tganalytics.dispatcher import DispatchError, TelegramScope
from tganalytics.dispatcher.registry import Registry

SCOPE = TelegramScope(100001, -1001000000002)


def test_registry_reserves_before_dispatch_and_recovers_without_a_second_launch(
    tmp_path,
):
    directory = tmp_path / "dispatcher"
    signal = {
        "event_key": "original",
        "kind": "owner_reaction",
        "chat_id": 42,
        "message_id": 91,
    }
    with Registry(directory, SCOPE) as store:
        store.ingest("stream", 1, [(signal, "👾:2026-12-08T11:00:00+00:00")])
        assert store.claim() == (signal, 1)
        store.begin_dispatch("original")
        assert store.cursor() == ("stream", 1)
        assert store.db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert stat.S_IMODE(directory.stat().st_mode) == 0o700
        assert stat.S_IMODE((directory / "state.sqlite3").stat().st_mode) == 0o600

    with Registry(directory, SCOPE) as store:
        store.recover_dispatches()
        store.ingest(
            "stream",
            2,
            [
                (
                    dict(signal, event_key="duplicate-key"),
                    "👾:2026-12-08T11:00:00+00:00",
                ),
                (
                    dict(signal, event_key="next-reaction"),
                    "👾:2026-12-08T11:00:03+00:00",
                ),
            ],
        )
        one = store.db.execute(
            "SELECT status,payload_json FROM dispatched_events WHERE event_key=?",
            ("original",),
        ).fetchone()
        assert tuple(one) == ("uncertain", None)
        assert store.claim()[0]["event_key"] == "next-reaction"
        assert store.claim() is None


def test_publication_lock_and_atomic_echo_lookup(tmp_path):
    with Registry(tmp_path / "state", SCOPE) as publisher, Registry(
        tmp_path / "state", SCOPE
    ) as reader:
        with publisher.lock("publisher"):
            with pytest.raises(DispatchError, match="publisher_already_running"):
                with reader.lock("publisher"):
                    pytest.fail("another publisher must not enter this lock")
            event = {
                "chat_id": SCOPE.channel_id,
                "message_id": 501,
                "reply_to_message_id": 420,
                "has_media": True,
            }
            assert not reader.is_publication_echo(event, "ref")
            intent = publisher.start_send(
                key="publication",
                part=0,
                fingerprint="fingerprint",
                reference="ref",
                reply_to=420,
                has_file=True,
                after_id=500,
            )
            assert reader.is_publication_echo(event, "ref")
            assert not reader.is_publication_echo(
                dict(event, reply_to_message_id=421), "ref"
            )
            assert not reader.is_publication_echo(event, "other")
            publisher.record_message(intent, 501)
            assert reader.is_publication_echo(event, None)
            assert not reader.is_publication_echo(dict(event, message_id=502), "ref")


def test_registry_rejects_a_different_owner_or_channel(tmp_path):
    with Registry(tmp_path / "state", SCOPE):
        for scope in (
            TelegramScope(100003, SCOPE.channel_id),
            TelegramScope(SCOPE.owner_id, -1001000000004),
        ):
            with pytest.raises(
                DispatchError, match="materials_registry_scope_mismatch"
            ):
                Registry(tmp_path / "state", scope)


def test_publisher_lock_expires_after_its_wait_budget(tmp_path):
    directory = tmp_path / "state"
    with Registry(directory, SCOPE) as first, Registry(directory, SCOPE) as second:
        with first.lock("publisher"):
            start = time.monotonic()
            with pytest.raises(DispatchError, match="publisher_already_running"):
                with second.lock("publisher", wait_seconds=0.15):
                    pytest.fail("publisher entered a lock held by another process")
            assert time.monotonic() - start >= 0.15
        with first.lock("dispatcher"):
            with pytest.raises(DispatchError, match="dispatcher_already_running"):
                with second.lock("dispatcher"):
                    pytest.fail("second dispatcher entered the lock")
