"""Persistence tests use artificial signal and order payloads only."""
from contextlib import closing
from datetime import datetime
import hashlib
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from overnight_v4.ledger import ConflictError, Ledger, LedgerError, digest


DAY, NEXT = "2025-09-30", "2025-10-09"
A, B = "600001.XSHG", "000002.XSHE"
NS = "replay:sample"


def signal(day=DAY, **changes):
    data = dict(date=day, asof=f"{day}T14:30:00+08:00", status="SIGNAL",
                strategy_version="sample", provenance={"availability": "recorded"},
                config_hash=digest({"threshold": 1}), input_hash=digest({"date": day}),
                picks=[{"symbol": A}, {"symbol": B}])
    return {**data, **changes}


def order(symbol=A, pnl=-12, **changes):
    data = dict(date=DAY, symbol=symbol, status="closed", net_pnl=pnl,
                entry=dict(timestamp=f"{DAY}T14:36:00+08:00", shares=100, cash_flow=-1005),
                exit=dict(timestamp=f"{NEXT}T09:31:00+08:00", shares=100, cash_flow=1005+pnl))
    return {**data, **changes}


class LedgerTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.path = Path(root.name) / "ledger.sqlite3"
        self.book = Ledger(self.path)

    def publish(self, **changes):
        return self.book.publish(signal(**changes), next_session=NEXT, namespace=NS)["signal_id"]

    def test_no_silent_recovery_or_reset(self):
        for raw in (b"", b"garbage", b'{"history":{}}'):
            self.path.write_bytes(raw)
            with self.assertRaises(LedgerError):
                Ledger(self.path)
            self.assertEqual(self.path.read_bytes(), raw)
        self.path.unlink()
        with self.assertRaises(LedgerError):
            self.book.signals()
        self.assertFalse(self.path.exists())

    def test_corrupt_content_fails_closed(self):
        sid = self.publish()
        self.book.verify(sid, session=NEXT, outcomes={A: order()})
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE observations SET payload='{}'")
        with self.assertRaises(LedgerError):
            self.book.verification(sid)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE signals SET payload='{}'")
        with self.assertRaises(LedgerError):
            self.publish()

    def test_invalid_dates_input_or_blocked_never_create_signals(self):
        for changes in (dict(day="2025-02-29"), dict(day="20250930"), dict(asof=DAY),
                        dict(asof=f"{DAY}T14:29:00+08:00"), dict(provenance={}),
                        dict(config_hash=""), dict(strategy_version=""), dict(input_hash="no"),
                        dict(picks=[]), dict(picks=[{"symbol": A}]*2), dict(status="RISK_OFF"),
                        dict(status="BLOCKED", picks=[]), dict(score=float("nan"))):
            with self.subTest(changes=changes), self.assertRaises(LedgerError):
                self.publish(**changes)
        for bad in (DAY, None, "2025-09-29", "2025-09-31"):
            with self.assertRaises(LedgerError):
                self.book.publish(signal(), next_session=bad, namespace=NS)
        self.assertEqual(self.book.signals(NS), [])

    def test_flat_decision_is_final(self):
        for status in ("RISK_OFF", "NO_SETUP"):
            frozen = self.book.publish(signal(status=status, picks=[]), next_session=NEXT,
                                       namespace="replay:" + status)
            result = self.book.verification(frozen["signal_id"])
            self.assertEqual(result["status"], "not_applicable")
            self.assertEqual(result["outcomes"], {})
            with self.assertRaises(ConflictError):
                self.book.publish(signal(), next_session=NEXT, namespace=frozen["namespace"])

    @patch("overnight_v4.ledger._now")
    def test_paper_release_gate_and_isolation(self, clock):
        clock.return_value = datetime.fromisoformat(f"{DAY}T14:30:00+08:00")
        historical = self.publish()
        for timestamp in (DAY+"T14:29:59", DAY+"T14:35:00", NEXT+"T14:31:00"):
            clock.return_value = datetime.fromisoformat(timestamp + "+08:00")
            with self.assertRaises(LedgerError):
                self.book.publish(signal(), next_session=NEXT)
        clock.return_value = datetime.fromisoformat(f"{DAY}T14:30:00+08:00")
        with self.assertRaises(LedgerError):
            self.book.publish(signal(provenance={"availability": "assumed"}), next_session=NEXT)
        item = self.book.publish(signal(), next_session=NEXT)
        sid = item["signal_id"]
        self.assertNotEqual(historical, sid)
        with self.assertRaises(LedgerError):
            self.book.verify(sid, session=NEXT, outcomes={A: order()})
        clock.return_value = datetime.fromisoformat(f"{NEXT}T09:30:59+08:00")
        with self.assertRaises(LedgerError):
            self.book.verify(sid, session=NEXT, outcomes={A: order()})
        clock.return_value = datetime.fromisoformat(f"{NEXT}T09:31:00+08:00")
        self.book.verify(sid, session=NEXT, outcomes={A: order()})
        self.assertEqual(self.book.publish(signal(), next_session=NEXT), item)
        self.assertEqual(self.book.signals(), [item])
        self.assertEqual(self.book.verification(historical)["outcomes"], {})

    def test_payload_and_session_frozen_across_restarts(self):
        original = self.book.publish(signal(), next_session=NEXT, namespace=NS)
        original["picks"].clear()
        fresh = Ledger(self.path)
        repeated = fresh.publish(dict(reversed(list(signal().items()))), next_session=NEXT, namespace=NS)
        self.assertEqual(repeated["picks"], signal()["picks"])
        self.assertEqual(repeated["published_at"], original["published_at"])
        for updated, day in [(signal(), "2025-10-10"), (signal(input_hash=digest("changed")), NEXT)]:
            with self.assertRaises(ConflictError):
                fresh.publish(updated, next_session=day, namespace=NS)
        self.assertEqual(fresh.signals(NS), [repeated])

    def test_gaps_partial_outcomes_and_closed_idempotency(self):
        sid = self.publish()
        for day in ("2025-10-01", "2025-10-10", None):
            with self.assertRaises(LedgerError):
                self.book.verify(sid, session=day, outcomes={A: order()})
        pending = self.book.verify(sid, session=NEXT, outcomes={A: order(), B: None})
        self.assertEqual(pending["status"], "pending")
        self.assertEqual(pending["pending"], [B])
        self.assertEqual(pending["outcomes"], {A: order()})
        with self.assertRaises(ConflictError):
            self.book.verify(sid, session=NEXT, outcomes={B: order(B), A: order(pnl=99)})
        self.assertEqual(self.book.verification(sid), pending)
        no_fill = order(B, status="no_fill", entry=None, exit=None, net_pnl=None)
        done = self.book.verify(sid, session=NEXT, outcomes={B: no_fill})
        self.assertEqual(done["status"], "complete")
        self.assertEqual(done["outcomes"], {A: order(), B: no_fill})
        for retry in ({A: None}, {}, {A: order()}):
            self.assertEqual(Ledger(self.path).verify(sid, session=NEXT, outcomes=retry), done)

    def test_unresolved_entry_can_only_be_completed_with_same_fill(self):
        sid = self.publish()
        missing = order(status="unresolved", entry=None, exit=None, net_pnl=None)
        held = order(status="unresolved", exit=None, net_pnl=None)
        self.book.verify(sid, session=NEXT, outcomes={A: missing})
        partial = self.book.verify(sid, session=NEXT, outcomes={A: held})
        self.assertEqual(partial["pending"], [A, B])
        changed = {**held, "entry": {**held["entry"], "cash_flow": -2005}}
        with self.assertRaises(ConflictError):
            self.book.verify(sid, session=NEXT, outcomes={A: changed})
        self.assertEqual(self.book.verify(sid, session=NEXT, outcomes={A: missing}), partial)
        self.assertEqual(self.book.verify(sid, session=NEXT, outcomes={A: order()})["pending"], [B])

    def test_wrong_fill_or_cash_flow_rejected(self):
        sid = self.publish()
        for malformed in (order(B), order(date=NEXT), order(exit_session=DAY),
                          order(entry=dict(timestamp=DAY+"T14:29:00+08:00")),
                          order(exit=dict(timestamp=DAY+"T14:45:00+08:00")),
                          order(net_pnl=0), order(net_pnl=None), order(net_pnl=float("inf"))):
            with self.assertRaises(LedgerError):
                self.book.verify(sid, session=NEXT, outcomes={A: malformed})
        self.assertEqual(self.book.verification(sid)["outcomes"], {})

    def test_batch_rolls_back_on_late_conflict_and_locks_run_identity(self):
        sid = self.publish()
        with self.assertRaises(ConflictError):
            with self.book.batch() as batch:
                batch.verify(sid, session=NEXT, outcomes={A: order()})
                batch.publish(signal(day=NEXT), next_session="2025-10-10", namespace=NS)
                batch.publish(signal(day=NEXT, input_hash=digest(1)), next_session="2025-10-10", namespace=NS)
        self.assertEqual(self.book.verification(sid)["outcomes"], {})
        self.assertEqual(len(self.book.signals(NS)), 1)
        for change in (dict(config_hash=digest(1)), dict(replay_range=[DAY, NEXT])):
            with self.assertRaises(ConflictError):
                self.book.publish(signal(day=NEXT, **change), next_session="2025-10-10", namespace=NS)

    def test_freeze_replay_metadata_before_any_signal(self):
        metadata = {"input_hash": digest("entire dataset"), "range": [DAY, NEXT]}
        self.assertIsNone(self.book.run_metadata(NS))
        with self.book.batch() as batch:
            batch.freeze_run(NS, metadata)
        self.assertEqual(self.book.freeze_run(NS, metadata), metadata)
        with self.assertRaises(ConflictError):
            self.book.freeze_run(NS, {"input_hash": digest("other")})
        self.assertEqual(self.book.run_metadata(NS), metadata)
        self.assertEqual(self.book.signals(NS), [])
        with self.assertRaises(LedgerError):
            self.book.freeze_run("published", metadata)

    def test_legacy_quarantine_exact_bytes_only(self):
        source = self.path.with_name("state.json")
        raw = b'{"history":{"2025-09-30":{"picks":[{}],"win_rate":1}}}\n'
        source.write_bytes(raw)
        checksum = self.book.import_legacy(source)
        self.assertEqual(checksum, hashlib.sha256(raw).hexdigest())
        self.assertEqual(self.book.import_legacy(source), checksum)
        self.assertEqual(source.read_bytes(), raw)
        source.write_bytes(b"{")
        with self.assertRaises(LedgerError):
            self.book.import_legacy(source)
        self.assertEqual(self.book.legacy(checksum), raw)
        self.assertEqual(self.book.signals(), [])
        self.assertEqual(self.book.signals(NS), [])
