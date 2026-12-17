"""Point-in-time CSV boundary for the Shanghai/Shenzhen overnight model.

calendar.csv is the supplied exchange session list. Each master.csv slice is the
*entire pre-open universe for that date*, verified against a historical security
master by the supplier. Never reconstruct it from today's listing or EOD status.
A verified flag is a supplier attestation, not independent identity verification.

Prices are raw yuan, volume shares, amount yuan per bar. For traded stock bars,
amount / volume must fall within the bar's range, allowing one cent per share
for rounding. This is an input quality rule, not an exchange rule. Index turnover
aggregates constituent trades and cannot be compared to index points.
Minute timestamps are
right endpoints in Shanghai time. For historical replay only, absent available_at
means a bar was available exactly at its end. Daily bars are final prior sessions.
adj_factor is the positive cumulative adjustment known on that date (index = 1).
Only snapshot.daily OHLC is rescaled by factor[d] / factor[T] for indicators.
Execution always uses raw minute prices. This does not model overnight cash,
share or merger entitlements. Execution code must separately gate such events.
"""
from __future__ import annotations

import csv
import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd


TZ = "Asia/Shanghai"
BENCHMARK = "000001.XSHG"
SCHEMA_VERSION = "v4.1"
# SSE announcement [2025] 45. This guard catches the legacy 2026-09-25
# error. It is not a generator or a substitute for a full supplied calendar.
# https://www.sse.com.cn/disclosure/announcement/general/c/c_20251222_10802507.shtml
_SSE_2026_CLOSURES = {
    date.strftime("%Y-%m-%d")
    for start, end in [("01-01", "01-03"), ("02-15", "02-23"), ("04-04", "04-06"),
                       ("05-01", "05-05"), ("06-19", "06-21"), ("09-25", "09-27"),
                       ("10-01", "10-07")]
    for date in pd.date_range("2026-" + start, "2026-" + end)
}
OHLC = ["open", "high", "low", "close"]
VALUES = [*OHLC, "volume", "amount"]
MASTER = ["date", "symbol", "name", "board", "sector", "status", "risk",
          "verified", "adj_factor", "limit_up", "limit_down"]
DAILY = ["date", "symbol", *VALUES, "adj_factor"]
MINUTES = ["timestamp", "symbol", *VALUES]
# Regression guards for known legacy identity errors. A full historical master
# still has to be supplied, including dated renames, suspensions and exits.
_BAD_PAIRS = {("002970.XSHE", "锐捷网络"), ("688018.XSHG", "银之杰")}
_BOARD_PATTERNS = {
    "MAIN": r"(?:60[0135]\d{3}\.XSHG|00[0123]\d{3}\.XSHE)",
    "CHINEXT": r"30[01]\d{3}\.XSHE",
    "STAR": r"688\d{3}\.XSHG",
}


class DataError(ValueError):
    """Missing, ambiguous or unusable input. Never interpret as a risk-off signal."""


@dataclass(frozen=True)
class Snapshot:
    day: str
    asof: pd.Timestamp
    benchmark: str
    master: pd.DataFrame
    prior_sessions: tuple[str, ...]
    daily: dict[str, pd.DataFrame]
    minutes: dict[str, pd.DataFrame]
    today: dict[str, dict[str, float]]
    excluded: dict[str, str]
    coverage: float
    provenance: dict
    input_hash: str


def _dates(values: pd.Series, context: str) -> None:
    if (not values.str.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}").all()
            or pd.to_datetime(values, format="%Y-%m-%d", errors="coerce").isna().any()):
        raise DataError(f"{context}: expected valid YYYY-MM-DD dates")


def _timestamps(values: pd.Series, context: str) -> pd.Series:
    # Reject offsets other than Shanghai's; never convert a UTC clock as local.
    pattern = r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T]\d\d:\d\d(?::\d\d(?:\.\d{1,9})?)?(?:\+08:00)?"
    if not values.str.fullmatch(pattern).all():
        raise DataError(f"{context}: expected Shanghai local timestamps or +08:00")
    result = pd.to_datetime(values.str.removesuffix("+08:00"), format="ISO8601", errors="coerce")
    if result.isna().any():
        raise DataError(f"{context}: invalid timestamp")
    return result.dt.tz_localize(TZ)


def expected_minutes(day: str, cutoff: str = "15:00") -> pd.DatetimeIndex:
    """Exchange minute ends, without fabricating data over lunch or after cutoff."""
    if not isinstance(cutoff, str) or not re.fullmatch(r"\d\d:\d\d", cutoff):
        raise DataError("cutoff must be HH:MM")
    try:
        end = pd.Timestamp(f"{day} {cutoff}", tz=TZ)
        morning = pd.date_range(f"{day} 09:31", f"{day} 11:30", freq="min", tz=TZ)
        afternoon = pd.date_range(f"{day} 13:01", f"{day} 15:00", freq="min", tz=TZ)
    except ValueError as exc:
        raise DataError("invalid date or cutoff") from exc
    times = morning.append(afternoon)
    if end not in times:
        raise DataError(f"not a trading minute end: {cutoff}")
    return times[times <= end]


def _read(folder: Path, stem: str, required: list[str]) -> pd.DataFrame:
    path = folder / f"{stem}.csv"
    try:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            header = next(csv.reader(stream), [])
        missing = set(required) - set(header)
        if missing or len(set(header)) != len(header):
            raise DataError(f"{path.name}: duplicate columns or missing {sorted(missing)}")
        columns = list(required)
        if stem != "calendar" and "available_at" in header:
            columns.append("available_at")
        if "schema_version" in header:
            columns.append("schema_version")
        # Extra labels, including EOD fields, never escape to the selector.
        # Bound string allocations on multi-million-row minute archives. A
        # malformed numeric value becomes NaN and fails only when in scope.
        parts = []
        with pd.read_csv(path, usecols=columns, dtype=str, na_filter=False,
                         chunksize=200_000) as chunks:
            for chunk in chunks:
                if stem == "minutes":
                    for field in VALUES:
                        chunk[field] = pd.to_numeric(chunk[field], errors="coerce").astype(float)
                    chunk["timestamp"] = _timestamps(chunk.timestamp, stem)
                if "available_at" in chunk:
                    chunk["available_at"] = _timestamps(chunk["available_at"], f"{stem} available_at")
                parts.append(chunk[columns])
        frame = pd.concat(parts, ignore_index=True)
    except (OSError, UnicodeError, csv.Error, pd.errors.ParserError) as exc:
        raise DataError(f"{path.name}: {exc}") from exc
    if "schema_version" in frame and not frame.pop("schema_version").eq(SCHEMA_VERSION).all():
        raise DataError(f"{path.name}: unsupported schema_version")
    if "date" in frame:
        _dates(frame["date"], stem)
    return frame


def _positive(frame: pd.DataFrame, fields: list[str], context: str) -> None:
    for field in fields:
        values = pd.to_numeric(frame[field], errors="coerce").astype(float)
        if not (np.isfinite(values) & (values > 0)).all():
            raise DataError(f"{context}: invalid {field}")
        frame[field] = values


def _validate_bars(frame: pd.DataFrame, key: str, context: str) -> None:
    if frame.duplicated(["symbol", key]).any():
        raise DataError(f"{context}: duplicate {key}")
    _positive(frame, OHLC, context)
    lo, hi = frame["low"], frame["high"]
    if key == "timestamp":
        # Historical vendors may explicitly publish an unchanged, untraded
        # minute, including during the closing auction. Never synthesize it.
        vol, amount = frame.volume, frame.amount
        traded = (vol > 0) & (amount > 0)
        idle = (vol == 0) & (amount == 0) & (lo == hi)
        if not (np.isfinite(vol) & np.isfinite(amount) & (traded | idle)).all():
            raise DataError(f"{context}: invalid volume/amount")
    else:
        _positive(frame, ["volume", "amount"], context)
    if not (frame["open"].between(lo, hi) & frame["close"].between(lo, hi)).all():
        raise DataError(f"{context}: invalid OHLC range")
    stocks = frame.loc[(frame.symbol != BENCHMARK) & (frame.volume > 0)]
    vwap = stocks.amount / stocks.volume
    if not vwap.between(stocks.low - 0.01, stocks.high + 0.01).all():
        raise DataError(f"{context}: amount/volume outside stock price range, check units")


def _master(frame: pd.DataFrame, day: str) -> pd.DataFrame:
    if frame.empty or frame["symbol"].duplicated().any():
        raise DataError(f"{day}: missing or duplicate master")
    if not frame["verified"].eq("1").all():
        raise DataError(f"{day}: unverified identity")
    frame["verified"] = 1
    if "available_at" in frame and (frame["available_at"] > pd.Timestamp(f"{day} 09:30", tz=TZ)).any():
        raise DataError(f"{day}: master was unavailable at open")
    for field in ("name", "sector"):
        if frame[field].str.strip().isin(["", "nan", "None", "未知", "UNKNOWN"]).any():
            raise DataError(f"{day}: missing {field}")
    for row in frame.itertuples(index=False):
        if row.board not in _BOARD_PATTERNS or not re.fullmatch(_BOARD_PATTERNS[row.board], row.symbol):
            raise DataError(f"{day}: invalid symbol/board {row.symbol} {row.board}")
        if row.status not in {"TRADING", "SUSPENDED", "DELISTED"} or row.risk not in {"NORMAL", "ST", "DELISTING"}:
            raise DataError(f"{day}: invalid status/risk {row.symbol}")
        name = "".join(row.name.upper().split())
        if (row.symbol, name) in _BAD_PAIRS:
            raise DataError(f"{day}: legacy identity mismatch {row.symbol} {row.name}")
        if row.risk == "NORMAL" and re.match(r"^(?:S?\*?ST|退市)", name):
            raise DataError(f"{day}: risk mismatch {row.symbol}")
        # SSE listing termination notice (2025) 075, effective 2025-09-05.
        if row.symbol == "601989.XSHG" and day >= "2025-09-05" and row.status != "DELISTED":
            raise DataError(f"{day}: 601989.XSHG delisted")
    _positive(frame, ["adj_factor"], f"{day} master")
    trading = frame["status"].eq("TRADING")
    for col in ("limit_up", "limit_down"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce").astype(float)
    valid = (np.isfinite(frame.limit_up) & np.isfinite(frame.limit_down)
             & (frame.limit_down > 0) & (frame.limit_up > frame.limit_down))
    if (trading & ~valid).any():
        raise DataError(f"{day}: missing or invalid price limits")
    return frame.set_index("symbol").sort_index()


def _check_limits(bars: pd.DataFrame, master: pd.DataFrame) -> None:
    limits = master.reindex(bars.symbol)
    if (bars.low.to_numpy() < limits.limit_down.to_numpy()).any() or (
            bars.high.to_numpy() > limits.limit_up.to_numpy()).any():
        raise DataError("minute price outside raw limit band")


def _fingerprint(meta: dict, *frames: pd.DataFrame) -> str:
    digest = hashlib.sha256(json.dumps(meta, sort_keys=True).encode())
    for frame in frames:
        digest.update(json.dumps(list(frame.columns)).encode())
        digest.update(pd.util.hash_pandas_object(frame, index=False).to_numpy("<u8").tobytes())
    return digest.hexdigest()


class MarketData:
    """Read historical data once. Pass only snapshot() to the signal algorithm."""

    @classmethod
    def from_csv(cls, folder: str | Path) -> MarketData:
        return cls(Path(folder))

    def __init__(self, folder: Path):
        calendar = _read(folder, "calendar", ["date"])
        dates = calendar["date"]
        if dates.empty or dates.duplicated().any() or (pd.to_datetime(dates).dt.weekday >= 5).any():
            raise DataError("calendar: empty, duplicate or weekend session")
        if dates.isin(_SSE_2026_CLOSURES).any():
            raise DataError("calendar: 2026 SSE holiday listed as a session")
        self.sessions = tuple(sorted(dates))
        self._positions = {day: i for i, day in enumerate(self.sessions)}
        self.benchmark = BENCHMARK
        self._master = _read(folder, "master", MASTER).set_index("date", drop=False)
        self._daily = _read(folder, "daily", DAILY).set_index("date", drop=False)
        bars = _read(folder, "minutes", MINUTES)
        # Keep each session contiguous. Replay requests several prefixes per
        # session, so a linear scan of the entire archive per order is costly.
        bars.index = bars.timestamp.dt.normalize()
        self._minutes = (bars if bars.index.is_monotonic_increasing
                         else bars.sort_index(kind="stable"))

    def _position(self, day: str) -> int:
        if day not in self._positions:
            raise DataError(f"not an exchange session: {day}")
        return self._positions[day]

    def next_session(self, day: str) -> str:
        pos = self._position(day) + 1
        if pos == len(self.sessions):
            raise DataError(f"no next session supplied for {day}")
        return self.sessions[pos]

    def master_at(self, day: str) -> pd.DataFrame:
        self._position(day)
        if day not in self._master.index:
            raise DataError(f"{day}: no dated master")
        return _master(self._master.loc[[day]].reset_index(drop=True), day)

    def _day_bars(self, day: str) -> pd.DataFrame:
        key = pd.Timestamp(day, tz=TZ)
        if key not in self._minutes.index:
            raise DataError(f"{day}: missing minutes")
        return self._minutes.loc[key:key].reset_index(drop=True)

    def bars(self, symbol: str, day: str, cutoff: str = "15:00") -> pd.DataFrame:
        """Raw replay tape, possibly partial. Caller must check its fill window."""
        self._position(day)
        tape = self._day_bars(day)
        expected = expected_minutes(day, cutoff)
        tape = tape.loc[(tape.symbol == symbol) & (tape.timestamp <= expected[-1])]
        tape = tape.sort_values("timestamp", ignore_index=True)
        if tape.empty or not tape.timestamp.isin(expected).all():
            raise DataError(f"{day} {symbol}: missing or out-of-session minutes")
        if "available_at" in tape and (tape.available_at < tape.timestamp).any():
            raise DataError("minutes: available_at before bar close")
        _validate_bars(tape, "timestamp", f"{day} {symbol}")
        if symbol != self.benchmark:
            master = self.master_at(day)
            if symbol not in master.index or master.at[symbol, "status"] != "TRADING":
                raise DataError(f"{day} {symbol}: missing or non-trading master")
            _check_limits(tape, master)
        return tape

    def snapshot(self, day: str, cutoff: str = "14:30", lookback: int = 20,
                 min_coverage: float = 0.95, require_available_at: bool = False) -> Snapshot:
        pos = self._position(day)
        if not isinstance(lookback, int) or lookback < 1 or pos < lookback:
            raise DataError(f"{day}: insufficient calendar for lookback={lookback}")
        if not (0 < min_coverage <= 1):
            raise DataError("min_coverage must be in (0, 1]")
        prior = self.sessions[pos - lookback:pos]
        expected = expected_minutes(day, cutoff)
        asof = expected[-1]
        master = self.master_at(day)
        excluded = {sym: (row.status if row.status != "TRADING" else row.risk)
                    for sym, row in master.iterrows()
                    if row.status != "TRADING" or row.risk != "NORMAL"}
        eligible = sorted(set(master.index) - set(excluded))
        if not eligible:
            raise DataError(f"{day}: no eligible securities for coverage")
        universe = [self.benchmark, *eligible]
        # Restrict both event and knowledge times before validating, aggregating
        # or hashing. In particular, today's finished daily bar is never read.
        tape = self._day_bars(day)
        recorded = "available_at" in tape
        availability = {"minutes": recorded, "daily": "available_at" in self._daily,
                        "master": "available_at" in master}
        if require_available_at and not all(availability.values()):
            raise DataError("recorded minute, daily and master available_at required")
        tape = tape.loc[(tape.timestamp <= asof) & tape.symbol.isin(universe)]
        if recorded:
            if (tape.available_at < tape.timestamp).any():
                raise DataError("minutes: available_at before bar close")
            tape = tape.loc[tape.available_at <= asof]
        tape = tape.sort_values(["symbol", "timestamp"], ignore_index=True)
        if not tape.timestamp.isin(expected).all():
            raise DataError(f"{day}: out-of-session minutes")
        _validate_bars(tape, "timestamp", f"{day} minutes")
        _check_limits(tape.loc[tape.symbol != self.benchmark], master)
        dates = [s for s in prior if s in self._daily.index]
        hist = self._daily.loc[dates].reset_index(drop=True)
        hist = hist.loc[hist.symbol.isin(universe)]
        if "available_at" in hist:
            if (hist.available_at < pd.to_datetime(hist.date).dt.tz_localize(TZ) + pd.Timedelta(hours=15)).any():
                raise DataError("daily available_at before close")
            hist = hist.loc[hist.available_at <= asof]
        hist = hist.sort_values(["symbol", "date"], ignore_index=True)
        _validate_bars(hist, "date", f"{day} daily")
        _positive(hist, ["adj_factor"], "daily")
        if not hist.loc[hist.symbol == self.benchmark, "adj_factor"].eq(1).all():
            raise DataError("benchmark factor must be 1")

        minute_groups = {s: group for s, group in tape.groupby("symbol", sort=False)}
        daily_groups = {s: group for s, group in hist.groupby("symbol", sort=False)}
        minutes, daily, today = {}, {}, {}
        for symbol in universe:
            m, d = minute_groups.get(symbol), daily_groups.get(symbol)
            if m is None or len(m) != len(expected) or m.volume.iloc[-1] == 0:
                reason = "missing, stale or incomplete minutes"
            elif d is None or tuple(d.date) != prior:
                reason = "missing or incomplete daily history"
            else:
                reason = None
            if reason:
                if symbol == self.benchmark:
                    raise DataError(f"{day} benchmark: {reason}")
                excluded[symbol] = reason
                continue
            minutes[symbol] = m.reset_index(drop=True)
            trades = m.loc[m.volume > 0]
            today[symbol] = dict(open=float(trades.open.iloc[0]), high=float(trades.high.max()),
                                 low=float(trades.low.min()), close=float(trades.close.iloc[-1]),
                                 volume=float(trades.volume.sum()), amount=float(trades.amount.sum()))
            adjusted = d.reset_index(drop=True)
            if symbol != self.benchmark:
                with np.errstate(over="ignore", under="ignore"):
                    ratio = adjusted.adj_factor / master.at[symbol, "adj_factor"]
                    adjusted[OHLC] = adjusted[OHLC].mul(ratio, axis=0)
                prices = adjusted[OHLC].to_numpy()
                if not (np.isfinite(prices) & (prices > 0)).all():
                    raise DataError(f"{day} {symbol}: invalid adjusted prices")
            if not np.isfinite(list(today[symbol].values())).all():
                raise DataError(f"{day} {symbol}: invalid aggregate")
            daily[symbol] = adjusted
        coverage = (len(minutes) - 1) / len(eligible)
        if coverage < min_coverage:
            raise DataError(f"{day}: coverage {coverage:.2%} below {min_coverage:.2%}: {excluded}")
        provenance = dict(schema_version=SCHEMA_VERSION, timezone=TZ,
                          availability=("recorded" if all(availability.values()) else
                                        "partial" if recorded else "assumed_bar_end"),
                          recorded_fields=availability,
                          master="preopen_supplier_verified", daily="prior_sessions",
                          benchmark=self.benchmark, lookback=lookback, min_coverage=min_coverage)
        fingerprint = _fingerprint(dict(provenance, day=day, cutoff=cutoff, prior=prior),
                                   master.reset_index(), hist, tape)
        return Snapshot(day, asof, self.benchmark, master, prior, daily, minutes,
                        today, excluded, coverage, provenance, fingerprint)
