"""Append-only paper signals and per-symbol verification in a local SQLite file.

The caller supplies next_session from the exchange calendar. The ledger never
infers it from weekdays, data availability, or the date verification is run.
"""
from contextlib import closing, contextmanager
from copy import copy
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile


SHANGHAI = timezone(timedelta(hours=8))
_SCHEMA = """
CREATE TABLE signals (
    id TEXT PRIMARY KEY, namespace TEXT NOT NULL, day TEXT NOT NULL,
    payload TEXT NOT NULL, published_at TEXT NOT NULL, checksum TEXT NOT NULL, UNIQUE(namespace, day)
);
CREATE TABLE observations (
    id TEXT NOT NULL REFERENCES signals(id), symbol TEXT NOT NULL,
    stage INTEGER NOT NULL, payload TEXT NOT NULL, checksum TEXT NOT NULL,
    PRIMARY KEY(id, symbol, stage)
);
CREATE TABLE runs (namespace TEXT PRIMARY KEY, metadata TEXT NOT NULL, checksum TEXT NOT NULL);
CREATE TABLE legacy (checksum TEXT PRIMARY KEY, raw BLOB NOT NULL);
PRAGMA user_version=1;
"""


class LedgerError(ValueError):
    """Invalid data, unreadable store or unsupported format."""


class ConflictError(LedgerError):
    """An immutable record would have changed."""


def _now():
    return datetime.now(SHANGHAI)


def _json(value):
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False,
                          separators=(",", ":"))
    except (ValueError, TypeError) as exc:
        raise LedgerError("expected finite JSON data") from exc


def digest(value):
    return sha256(_json(value).encode()).hexdigest()


def _day(value):
    try:
        if date.fromisoformat(value).isoformat() == value:
            return value
    except (ValueError, TypeError):
        pass
    raise LedgerError(f"expected YYYY-MM-DD: {value!r}")


def _stamp(value, day):
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is not None and dt.astimezone(SHANGHAI).date().isoformat() == day:
            return dt.astimezone(SHANGHAI)
    except (ValueError, TypeError, OverflowError):
        pass
    raise LedgerError(f"expected timestamp with offset for {day}")


def _validate(signal, session, namespace):
    if not isinstance(namespace, str) or not re.fullmatch(r"published|replay:[A-Za-z0-9_.-]+", namespace):
        raise LedgerError("namespace must be published or replay:<run_id>")
    if not isinstance(signal, dict) or {"namespace", "next_session", "signal_id", "published_at"} & signal.keys():
        raise LedgerError("expected an unwrapped strategy result")
    day = _day(signal.get("date"))
    if _day(session) <= day:
        raise LedgerError("expected a later exchange session")
    status, picks = signal.get("status"), signal.get("picks")
    if status not in ("SIGNAL", "NO_SETUP", "RISK_OFF"):
        raise LedgerError("blocked or unknown signal status")
    if not isinstance(picks, list) or bool(picks) != (status == "SIGNAL"):
        raise LedgerError("signal status disagrees with picks")
    seen = set()
    for pick in picks:
        symbol = pick.get("symbol") if isinstance(pick, dict) else None
        if not isinstance(symbol, str) or not symbol.strip() or symbol in seen:
            raise LedgerError("missing or duplicate symbol")
        seen.add(symbol)
    version, source = signal.get("strategy_version"), signal.get("provenance")
    if not isinstance(version, str) or not version.strip() or not isinstance(source, dict) or not source:
        raise LedgerError("missing strategy version or provenance")
    for key in ("config_hash", "input_hash"):
        if not isinstance(signal.get(key), str) or not re.fullmatch("[0-9a-f]{64}", signal[key]):
            raise LedgerError(f"invalid {key}")
    asof = _stamp(signal.get("asof"), day)
    if asof.time() != time(14, 30):
        raise LedgerError("expected a 14:30 Shanghai signal")
    if "execution_config" in signal and digest(signal["execution_config"]) != signal.get("execution_hash"):
        raise LedgerError("execution hash mismatch")
    return asof


def _stage(row, symbol, signal):
    """A missing observation can progress to a frozen entry, then to a final result."""
    if not isinstance(row, dict) or row.get("symbol") != symbol or row.get("date") != signal["date"]:
        raise LedgerError("order does not match the frozen signal")
    if row.get("exit_session", signal["next_session"]) != signal["next_session"]:
        raise LedgerError("wrong exit session")
    entry, exit_, pnl = row.get("entry"), row.get("exit"), row.get("net_pnl")
    released = signal["namespace"] == "published"
    attempt = datetime.combine(date.fromisoformat(signal["date"]), time(14, 36), SHANGHAI)
    if released and (entry is not None or row.get("status") == "no_fill") and attempt > _now():
        raise LedgerError("paper entry bar is not available yet")
    if entry is not None:
        if (not isinstance(entry, dict) or type(entry.get("shares")) is not int
                or entry["shares"] <= 0 or type(entry.get("cash_flow")) not in (int, float)
                or entry["cash_flow"] >= 0):
            raise LedgerError("invalid entry")
        stamp = _stamp(entry.get("timestamp"), signal["date"])
        if stamp != attempt or (released and stamp <= _stamp(signal["published_at"], signal["date"])):
            raise LedgerError("expected post-signal 14:36 entry bar")
    if row.get("status") == "closed":
        if entry is None or not isinstance(exit_, dict) or type(pnl) not in (int, float):
            raise LedgerError("closed order requires both fills and net P&L")
        sold = _stamp(exit_.get("timestamp"), signal["next_session"])
        if not (time(9, 31) <= sold.time() <= time(11, 30) or time(13, 1) <= sold.time() <= time(14, 30)):
            raise LedgerError("exit outside simulated trading minutes")
        if released and sold > _now():
            raise LedgerError("paper exit bar is not available yet")
        flows = entry.get("cash_flow"), exit_.get("cash_flow")
        if (any(type(x) not in (int, float) for x in flows)
                or sum(Decimal(str(x)) for x in flows) != Decimal(str(pnl))
                or entry.get("shares") != exit_.get("shares")):
            raise LedgerError("closed order disagrees with fills")
        return 2
    if exit_ is None and pnl is None:
        if row.get("status") == "no_fill" and entry is None:
            return 2
        if row.get("status") == "unresolved":
            return int(entry is not None)
    raise LedgerError("inconsistent verification result")


def _record(row):
    signal_id, namespace, day, payload, published_at, checksum = row
    if digest([signal_id, published_at]) != checksum:
        raise LedgerError("publication timestamp checksum mismatch")
    signal = json.loads(payload)
    if (digest(signal) != signal_id or signal["date"] != day or signal["namespace"] != namespace):
        raise LedgerError("signal checksum or index mismatch")
    return dict(signal, signal_id=signal_id, published_at=published_at)


class Ledger:
    """Each operation uses one short transaction. Returned values are detached copies."""

    def __init__(self, path):
        self.path = Path(path).absolute()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            # Publish only a complete database, without replacing another initializer.
            with tempfile.TemporaryDirectory(dir=self.path.parent) as folder:
                tmp = Path(folder) / "ledger"
                with closing(sqlite3.connect(tmp)) as db:
                    db.executescript(_SCHEMA)
                tmp.chmod(0o600)
                try:
                    os.link(tmp, self.path)
                except FileExistsError:
                    pass
        with self._transaction() as db:
            if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise LedgerError("ledger integrity check failed")

    @contextmanager
    def batch(self):
        """Group a complete replay in one transaction, including late-day conflicts."""
        with self._transaction(write=True) as db:
            scoped = copy(self)
            scoped._batch_db = db
            yield scoped

    _batch_db = None

    @contextmanager
    def _transaction(self, write=False):
        if self._batch_db is not None:
            yield self._batch_db
            return
        try:
            # mode=rw also prevents an accidental reset if a store disappears.
            with closing(sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True, timeout=30)) as db:
                db.execute("PRAGMA foreign_keys=ON")
                with db:
                    db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                    if db.execute("PRAGMA user_version").fetchone() != (1,):
                        raise LedgerError("unknown or empty ledger, refusing to initialize over it")
                    yield db
        except (sqlite3.Error, json.JSONDecodeError) as exc:
            raise LedgerError(f"ledger failure: {exc}") from exc

    def run_metadata(self, namespace):
        """Read a run manifest independently from the point-in-time signals."""
        with self._transaction() as db:
            row = db.execute("SELECT metadata, checksum FROM runs WHERE namespace=?", (namespace,)).fetchone()
            if row is None:
                return None
            if digest([namespace, row[0]]) != row[1]:
                raise LedgerError("run metadata checksum mismatch")
            return json.loads(row[0])

    def freeze_run(self, namespace, metadata):
        """Bind a replay ID even if every session was blocked."""
        if not isinstance(namespace, str) or not re.fullmatch(r"replay:[A-Za-z0-9_.-]+", namespace):
            raise LedgerError("expected replay:<run_id>")
        if not isinstance(metadata, dict) or not metadata:
            raise LedgerError("expected nonempty run metadata")
        payload = _json(metadata)
        with self.batch() as batch:
            previous = batch.run_metadata(namespace)
            if previous is not None:
                if payload != _json(previous):
                    raise ConflictError("replay metadata changed, use a new run_id")
                return previous
            db = batch._batch_db
            if db.execute("SELECT 1 FROM signals WHERE namespace=?", (namespace,)).fetchone():
                raise ConflictError("cannot retroactively tag an existing replay")
            db.execute("INSERT INTO runs VALUES(?,?,?)", (namespace, payload, digest([namespace, payload])))
            return json.loads(payload)

    def publish(self, signal, *, next_session, namespace="published"):
        """Freeze one paper signal per day and namespace, including intentional flat days."""
        signal = json.loads(_json(signal))
        asof = _validate(signal, next_session, namespace)
        signal.update(namespace=namespace, next_session=next_session)
        signal_id = digest(signal)
        with self._transaction(write=True) as db:
            row = db.execute("SELECT * FROM signals WHERE namespace=? AND day=?",
                             (namespace, signal["date"])).fetchone()
            if row:
                original = _record(row)
                if original["signal_id"] != signal_id:
                    raise ConflictError(f"{namespace} already frozen on {signal['date']}")
                return original
            if namespace != "published":
                first = db.execute("SELECT * FROM signals WHERE namespace=? LIMIT 1", (namespace,)).fetchone()
                identity = ("strategy_version", "config_hash", "execution_hash", "replay_range")
                if first:
                    previous = _record(first)
                    if any(signal.get(k) != previous.get(k) for k in identity):
                        raise ConflictError("replay range or parameters changed, use a new run_id")
            now = _now()
            if namespace == "published":
                if signal["provenance"].get("availability") != "recorded":
                    raise LedgerError("paper publication requires recorded availability")
                if now.date() != asof.date() or now < asof or now.time() >= time(14, 35):
                    raise LedgerError("paper publication requires today, asof <= now < 14:35 Shanghai")
            stamp = now.isoformat()
            row = signal_id, namespace, signal["date"], _json(signal), stamp, digest([signal_id, stamp])
            db.execute("INSERT INTO signals VALUES(?,?,?,?,?,?)", row)
            return _record(row)

    def signals(self, namespace="published"):
        with self._transaction() as db:
            rows = db.execute("SELECT * FROM signals WHERE namespace=? ORDER BY day", (namespace,))
            return [_record(row) for row in rows]

    def verification(self, signal_id):
        return self._verification(signal_id, None, {})

    def verify(self, signal_id, *, session, outcomes):
        """Merge partial observations atomically. Missing or older data cannot erase results."""
        if not isinstance(outcomes, dict):
            raise LedgerError("expected outcomes keyed by symbol")
        return self._verification(signal_id, _day(session), json.loads(_json(outcomes)))

    def _verification(self, signal_id, session, updates):
        with self._transaction(write=session is not None) as db:
            row = db.execute("SELECT * FROM signals WHERE id=?", (signal_id,)).fetchone()
            if row is None:
                raise LedgerError("unknown signal")
            signal = _record(row)
            target = signal["next_session"]
            if session is not None and session != target:
                raise LedgerError(f"expected session {target}")
            symbols = [p["symbol"] for p in signal["picks"]]
            if set(updates).difference(symbols):
                raise LedgerError("unexpected symbol")
            rows = db.execute("SELECT symbol, stage, payload, checksum FROM observations "
                              "WHERE id=? ORDER BY stage", (signal_id,))
            results, stages = {}, {}
            for symbol, stage, payload, checksum in rows:
                if digest([signal_id, symbol, stage, payload]) != checksum:
                    raise LedgerError("verification checksum mismatch")
                results[symbol], stages[symbol] = json.loads(payload), stage
            for symbol, outcome in updates.items():
                if outcome is None:
                    continue
                stage = _stage(outcome, symbol, signal)
                previous = stages.get(symbol, -1)
                if stage < previous:
                    continue
                if previous == 1:
                    for key in ("entry", "adj_factor", "requested_shares"):
                        if results[symbol].get(key) != outcome.get(key):
                            raise ConflictError(f"{symbol} entry already frozen")
                if previous == stage:
                    if stage == 2 and _json(outcome) != _json(results[symbol]):
                        raise ConflictError(f"{symbol} already verified")
                    continue
                payload = _json(outcome)
                key = (signal_id, symbol, stage, payload)
                db.execute("INSERT INTO observations VALUES(?,?,?,?,?)", (*key, digest(key)))
                results[symbol], stages[symbol] = outcome, stage
            pending = [symbol for symbol in symbols if stages.get(symbol) != 2]
            status = "pending" if pending else "complete" if symbols else "not_applicable"
            return dict(signal_id=signal_id, session=target, status=status,
                        pending=pending, outcomes=results)

    def import_legacy(self, path):
        """Archive exact V3 bytes only, never treat them as executable signals or results."""
        raw = Path(path).read_bytes()
        try:
            state = json.loads(raw)
        except (ValueError, UnicodeError) as exc:
            raise LedgerError("invalid legacy JSON") from exc
        if not isinstance(state, dict) or not isinstance(state.get("history"), dict):
            raise LedgerError("missing legacy history")
        checksum = sha256(raw).hexdigest()
        with self._transaction(write=True) as db:
            db.execute("INSERT OR IGNORE INTO legacy VALUES(?,?)", (checksum, raw))
        return checksum

    def legacy(self, checksum):
        with self._transaction() as db:
            row = db.execute("SELECT raw FROM legacy WHERE checksum=?", (checksum,)).fetchone()
            if row is None or sha256(row[0]).hexdigest() != checksum:
                raise LedgerError("legacy snapshot missing or damaged")
            return row[0]
