"""Resolve the NSE symbol universe and Yahoo Finance ticker variants."""

import csv
from pathlib import Path
from threading import Lock

import config

# Yahoo Finance occasionally uses a different symbol for an NSE listing.
YAHOO_ALIASES = {
    "HCL_INSYS": ["HCLTECH.NS"],
}


def resolve_universe_path():
    candidates = [
        config.UNIVERSE_LOCAL_FILE,
        config.UNIVERSE_FILE,
        Path.cwd() / "India.csv",
    ]
    seen = set()
    for candidate in candidates:
        try:
            key = candidate.resolve()
        except OSError:
            key = candidate
        if key in seen:
            continue
        seen.add(key)
        if candidate.exists():
            return candidate
    return config.UNIVERSE_LOCAL_FILE


def _normalise_ticker(value):
    return (value or "").strip().upper()


def load_nse_tickers(path=None, market=None, suffix=None):
    """Return canonical NSE symbols (base ticker + suffix) from the universe CSV."""
    universe_path = Path(path or resolve_universe_path())
    market = (market or config.UNIVERSE_MARKET).upper()
    suffix = config.UNIVERSE_SUFFIX if suffix is None else suffix

    tickers = set()
    with universe_path.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        fields = set(reader.fieldnames or [])
        missing = {"ticker", "market"} - fields
        if missing:
            raise ValueError(
                f"{universe_path} missing required column(s): {sorted(missing)}"
            )
        for row in reader:
            if _normalise_ticker(row.get("market")) != market:
                continue
            ticker = _normalise_ticker(row.get("ticker"))
            if not ticker or any(char in ticker for char in " ,\t/"):
                continue
            tickers.add(f"{ticker}{suffix}")
    return sorted(tickers)


_UNIVERSE_CACHE = {}
_UNIVERSE_CACHE_LOCK = Lock()


def _load_cached(logger=None):
    path = resolve_universe_path()
    try:
        stat = path.stat()
        fingerprint = (stat.st_size, stat.st_mtime_ns)
    except OSError:
        fingerprint = None

    with _UNIVERSE_CACHE_LOCK:
        cached = _UNIVERSE_CACHE.get(path)
        if cached is not None and cached[0] == fingerprint:
            return cached[1]

    symbols = load_nse_tickers(path)
    with _UNIVERSE_CACHE_LOCK:
        _UNIVERSE_CACHE[path] = (fingerprint, symbols)
    return symbols


def yahoo_candidates(symbol):
    """Return Yahoo Finance ticker variants for a canonical NSE symbol."""
    base = symbol[:-3] if symbol.endswith(".NS") else symbol
    candidates = [f"{base}.NS"]
    if "_" in base:
        candidates.append(f"{base.replace('_', '-')}.NS")
        candidates.append(f"{base.replace('_', '')}.NS")
    if "." in base:
        candidates.append(f"{base.replace('.', '')}.NS")
    candidates.extend(YAHOO_ALIASES.get(base, []))

    unique = []
    seen = set()
    for candidate in candidates:
        if candidate not in seen:
            seen.add(candidate)
            unique.append(candidate)
    return unique


def get_symbols(logger=None):
    """Return the symbols used for OHLCV collection."""
    if not config.UNIVERSE_ENABLED:
        return list(dict.fromkeys(config.SYMBOLS))
    try:
        symbols = _load_cached(logger)
    except Exception as exc:
        if logger is not None:
            logger.error(
                "Cannot load NSE universe from %s: %s; falling back to %d configured symbol(s)",
                resolve_universe_path(),
                exc,
                len(config.SYMBOLS),
            )
        return list(dict.fromkeys(config.SYMBOLS))
    if not symbols:
        if logger is not None:
            logger.error(
                "NSE universe is empty; falling back to %d configured symbol(s)",
                len(config.SYMBOLS),
            )
        return list(dict.fromkeys(config.SYMBOLS))
    return list(dict.fromkeys(symbols + list(config.SYMBOLS)))


def get_extended_symbols(logger=None):
    """Return symbols used for market depth/fundamentals."""
    if config.FULL_UNIVERSE_EXTENDED_DATA:
        symbols = get_symbols(logger)
        if logger is not None and len(symbols) > 100:
            logger.warning(
                "Full-universe extended data requested for %d symbols; "
                "this is slow and may hit provider rate limits",
                len(symbols),
            )
        return symbols
    return list(config.SYMBOLS)