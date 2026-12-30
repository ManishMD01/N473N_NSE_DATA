"""Airflow task entry points for the NSE pipeline.

Called by the DAGs in dags/. Each function returns None on success and
raises on failure so Airflow marks the task failed.
"""
import logging
import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR))

import config
from src import fetcher, market_calendar, storage, universe

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nse_airflow")


def run_intraday_cycle():
    if not config.LIVE_INTRADAY_ENABLED:
        logger.info("LIVE_INTRADAY_ENABLED is False; skipping live intraday")
        return
    now = market_calendar.now_ist()
    if not market_calendar.is_market_open(now):
        logger.info("Market closed at %s; skipping live intraday", now.isoformat())
        return
    try:
        from src import nse_quote, db
    except Exception as exc:
        raise RuntimeError(f"Cannot import nse_quote/db module: {exc}")
    symbols = universe.get_symbols(logger)
    quotes = nse_quote.fetch_all_quotes(symbols, logger)
    if not quotes:
        raise RuntimeError("No live quotes fetched for intraday")
    import pandas as pd
    rows = []
    for symbol, q in quotes.items():
        # Use NSE's last trade time (IST) as the timestamp, not system time.
        trade_time = q.get("trade_time_ist") or now.isoformat()
        rows.append({
            "timestamp": trade_time,
            "symbol": symbol,
            "live_price": q.get("live_price"),
            "last_traded_qty": q.get("last_traded_qty"),
        })
    frame = pd.DataFrame(rows, columns=config.LIVE_INTRADAY_COLUMNS)

    # Append to a per-day CSV for backup/portability
    date_dir = config.DATA_DIR / now.date().isoformat()
    date_dir.mkdir(parents=True, exist_ok=True)
    csv_path = date_dir / config.live_intraday_csv_name(now.date())
    if csv_path.exists() and csv_path.stat().st_size > 0:
        try:
            existing = pd.read_csv(csv_path)
            keys = set(zip(existing["timestamp"].astype(str), existing["symbol"].astype(str)))
            frame = frame[~frame.apply(lambda r: (str(r["timestamp"]), str(r["symbol"])) in keys, axis=1)]
        except Exception as exc:
            logger.debug("Could not de-duplicate existing intraday CSV: %s", exc)
    if not frame.empty:
        frame.to_csv(csv_path, mode="a", header=not csv_path.exists() or csv_path.stat().st_size == 0, index=False)

    ok = db.upsert_ohlcv_live(frame if not frame.empty else pd.DataFrame(rows, columns=config.LIVE_INTRADAY_COLUMNS))
    if ok == 0:
        raise RuntimeError(f"Live intraday upsert failed for {now.date().isoformat()}")
    logger.info("Live intraday complete for %s: %d row(s)", now.date().isoformat(), ok)


def run_final_fetch():
    """Fetch the completed 15:29 bar after market close, before compaction."""
    now = market_calendar.now_ist()
    today = now.date()
    symbols = universe.get_symbols(logger)
    bars = fetcher.fetch_symbols(symbols, logger)
    if not bars:
        raise RuntimeError("No usable bars fetched for final fetch")
    written = storage.save_latest_bars(
        bars,
        trading_date=today,
        now_ist=now,
        allow_partial=True,
        logger=logger,
    )
    total = sum(written.values())
    logger.info("Final post-close fetch wrote %d row(s)", total)


def run_eod_compact():
    today = market_calendar.now_ist().date()
    ok = storage.compact_day(today, logger)
    if not ok:
        raise RuntimeError(f"Compaction failed for {today.isoformat()}")
    logger.info("Compaction complete for %s", today.isoformat())


def compute_statistics():
    if not config.STATISTICS_ENABLED:
        logger.info("STATISTICS_ENABLED is False; skipping statistics")
        return
    try:
        from src import statistics as stats_module
    except Exception as exc:
        raise RuntimeError(f"Cannot import statistics module: {exc}")
    today = market_calendar.now_ist().date()
    ok = stats_module.compute_daily_statistics(today, logger)
    if not ok:
        raise RuntimeError(f"Statistics computation failed for {today.isoformat()}")
    logger.info("Statistics complete for %s", today.isoformat())


def compute_fundamentals():
    if not config.FUNDAMENTALS_ENABLED:
        logger.info("FUNDAMENTALS_ENABLED is False; skipping fundamentals")
        return
    try:
        from src import fundamentals
    except Exception as exc:
        raise RuntimeError(f"Cannot import fundamentals module: {exc}")
    symbols = universe.get_extended_symbols(logger)
    today = market_calendar.now_ist().date()
    ok = fundamentals.compute_and_store_fundamentals(symbols, today, logger)
    if not ok:
        raise RuntimeError(f"Fundamentals computation failed for {today.isoformat()}")
    logger.info("Fundamentals complete for %s", today.isoformat())


def compute_market_depth():
    """Capture end-of-day market depth (bid/ask/qty) plus institutional flow once daily after close."""
    if not config.MARKET_DEPTH_ENABLED:
        logger.info("MARKET_DEPTH_ENABLED is False; skipping market depth")
        return
    now_ist = market_calendar.now_ist()
    today = now_ist.date()
    try:
        from src import nse_quote
    except Exception as exc:
        raise RuntimeError(f"Cannot import nse_quote module: {exc}")
    try:
        from src import db
    except Exception as exc:
        raise RuntimeError(f"Cannot import db module: {exc}")
    import pandas as pd

    # ---- Per-symbol market depth (closing snapshot) ----
    symbols = universe.get_extended_symbols(logger)
    quotes = nse_quote.fetch_all_quotes(symbols, logger)
    rows = []
    for symbol, q in (quotes or {}).items():
        trade_time = q.get("trade_time_ist") or now_ist.isoformat()
        rows.append({
            "timestamp": trade_time,
            "symbol": symbol,
            "bid_price": q.get("bid_price"),
            "ask_price": q.get("ask_price"),
            "bid_qty": q.get("bid_qty"),
            "ask_qty": q.get("ask_qty"),
            "last_traded_qty": q.get("last_traded_qty"),
            "ingested_at_ist": now_ist.isoformat(),
        })
    depth_frame = pd.DataFrame(rows, columns=config.MARKET_DEPTH_COLUMNS) if rows else pd.DataFrame(columns=config.MARKET_DEPTH_COLUMNS)

    date_dir = config.DATA_DIR / today.isoformat()
    date_dir.mkdir(parents=True, exist_ok=True)
    depth_csv_path = date_dir / config.market_depth_csv_name(today)
    if not depth_frame.empty:
        if depth_csv_path.exists() and depth_csv_path.stat().st_size > 0:
            try:
                existing = pd.read_csv(depth_csv_path)
                keys = set(zip(existing["timestamp"].astype(str), existing["symbol"].astype(str)))
                depth_frame = depth_frame[~depth_frame.apply(
                    lambda r: (str(r["timestamp"]), str(r["symbol"])) in keys, axis=1)]
            except Exception as exc:
                logger.debug("Could not de-duplicate existing market depth CSV: %s", exc)
        depth_frame.to_csv(depth_csv_path, mode="a",
                           header=not depth_csv_path.exists() or depth_csv_path.stat().st_size == 0, index=False)

    ok = db.upsert_market_depth(depth_frame)
    if ok == 0:
        raise RuntimeError(f"Market depth upsert failed for {today.isoformat()}")
    logger.info("Market depth complete for %s: %d row(s)", today.isoformat(), ok)

    # ---- Institutional buy/sell flow (market-wide, after close) ----
    if not config.INSTITUTIONAL_FLOW_ENABLED:
        logger.info("INSTITUTIONAL_FLOW_ENABLED is False; skipping institutional flow")
        return
    flows = nse_quote.fetch_institutional_flow(logger)
    if not flows:
        logger.warning("No institutional flow data fetched for %s", today.isoformat())
        return
    ingested_at = now_ist.isoformat()
    flow_rows = []
    for f in flows:
        flow_rows.append({
            "date": f.get("date") or today.isoformat(),
            "category": f.get("category"),
            "gross_buy_value_cr": f.get("gross_buy_value_cr"),
            "gross_sell_value_cr": f.get("gross_sell_value_cr"),
            "net_value_cr": f.get("net_value_cr"),
            "net_activity": f.get("net_activity"),
            "ingested_at_ist": ingested_at,
        })
    flow_frame = pd.DataFrame(flow_rows, columns=config.INSTITUTIONAL_FLOW_COLUMNS)

    flow_csv_path = date_dir / config.institutional_flow_csv_name(today)
    if not flow_frame.empty:
        if flow_csv_path.exists() and flow_csv_path.stat().st_size > 0:
            try:
                existing = pd.read_csv(flow_csv_path)
                keys = set(zip(existing["date"].astype(str), existing["category"].astype(str)))
                flow_frame = flow_frame[~flow_frame.apply(
                    lambda r: (str(r["date"]), str(r["category"])) in keys, axis=1)]
            except Exception as exc:
                logger.debug("Could not de-duplicate existing institutional flow CSV: %s", exc)
        flow_frame.to_csv(flow_csv_path, mode="a",
                          header=not flow_csv_path.exists() or flow_csv_path.stat().st_size == 0, index=False)

    ok = db.upsert_institutional_flow(flow_frame)
    if ok == 0:
        raise RuntimeError(f"Institutional flow upsert failed for {today.isoformat()}")
    logger.info("Institutional flow complete for %s: %d row(s)", today.isoformat(), ok)


def compute_stock_performance():
    """Capture end-of-day stock performance snapshot after market close."""
    if not config.STOCK_PERFORMANCE_ENABLED:
        logger.info("STOCK_PERFORMANCE_ENABLED is False; skipping stock performance")
        return
    now_ist = market_calendar.now_ist()
    try:
        from src import nse_quote
    except Exception as exc:
        raise RuntimeError(f"Cannot import nse_quote module: {exc}")
    try:
        from src import db
    except Exception as exc:
        raise RuntimeError(f"Cannot import db module: {exc}")
    symbols = universe.get_extended_symbols(logger)
    today = now_ist.date()
    performances = nse_quote.fetch_all_stock_performance(symbols, logger)
    if not performances:
        raise RuntimeError(f"No stock performance snapshots fetched for {today.isoformat()}")
    rows = []
    ingested_at = now_ist.isoformat()
    for symbol, p in performances.items():
        rows.append({
            "date": p.get("date") or today.isoformat(),
            "symbol": symbol,
            "series": p.get("series"),
            "previous_close": p.get("previous_close"),
            "open": p.get("open"),
            "high": p.get("high"),
            "low": p.get("low"),
            "close": p.get("close"),
            "vwap": p.get("vwap"),
            "week_52_low": p.get("week_52_low"),
            "week_52_high": p.get("week_52_high"),
            "change_percent": p.get("change_percent"),
            "ingested_at_ist": ingested_at,
        })
    import pandas as pd
    frame = pd.DataFrame(rows, columns=config.STOCK_PERFORMANCE_COLUMNS)

    # Append to a per-day CSV for backup/portability
    date_dir = config.DATA_DIR / today.isoformat()
    date_dir.mkdir(parents=True, exist_ok=True)
    csv_path = date_dir / config.stock_performance_csv_name(today)
    if csv_path.exists() and csv_path.stat().st_size > 0:
        try:
            existing = pd.read_csv(csv_path)
            keys = set(zip(existing["symbol"].astype(str), existing["date"].astype(str)))
            frame = frame[~frame.apply(lambda r: (str(r["symbol"]), str(r["date"])) in keys, axis=1)]
        except Exception as exc:
            logger.debug("Could not de-duplicate existing stock performance CSV: %s", exc)
    if not frame.empty:
        frame.to_csv(csv_path, mode="a", header=not csv_path.exists() or csv_path.stat().st_size == 0, index=False)

    ok = db.upsert_stock_performance(frame if not frame.empty else pd.DataFrame(rows, columns=config.STOCK_PERFORMANCE_COLUMNS))
    if ok == 0:
        raise RuntimeError(f"Stock performance upsert failed for {today.isoformat()}")
    logger.info("Stock performance complete for %s: %d row(s)", today.isoformat(), ok)


def compute_market_fundamentals():
    """Capture daily market fundamentals (cap, P/E, P/B, debt/equity, ROE, EPS, etc.)."""
    if not config.MARKET_FUNDAMENTALS_ENABLED:
        logger.info("MARKET_FUNDAMENTALS_ENABLED is False; skipping market fundamentals")
        return
    try:
        from src import fundamentals, db
    except Exception as exc:
        raise RuntimeError(f"Cannot import fundamentals/db module: {exc}")
    symbols = universe.get_extended_symbols(logger)
    today = market_calendar.now_ist().date()
    rows = fundamentals.fetch_all_market_fundamentals(symbols, logger)
    if not rows:
        raise RuntimeError(f"No market fundamentals fetched for {today.isoformat()}")
    ingested_at = market_calendar.now_ist().isoformat()
    out_rows = []
    for r in rows:
        out_rows.append({
            "date": today.isoformat(),
            "symbol": r.get("symbol"),
            "sector": r.get("sector"),
            "industry": r.get("industry"),
            "market_cap": r.get("market_cap"),
            "pe_ratio": r.get("pe_ratio"),
            "pb_ratio": r.get("pb_ratio"),
            "debt_to_equity": r.get("debt_to_equity"),
            "roe": r.get("roe"),
            "enterprise_value": r.get("enterprise_value"),
            "eps_ttm": r.get("eps_ttm"),
            "dividend_yield": r.get("dividend_yield"),
            "book_value": r.get("book_value"),
            "face_value": r.get("face_value"),
            "ingested_at_ist": ingested_at,
        })
    import pandas as pd
    frame = pd.DataFrame(out_rows, columns=config.MARKET_FUNDAMENTALS_COLUMNS)

    date_dir = config.DATA_DIR / today.isoformat()
    date_dir.mkdir(parents=True, exist_ok=True)
    csv_path = date_dir / config.market_fundamentals_csv_name(today)
    if csv_path.exists() and csv_path.stat().st_size > 0:
        try:
            existing = pd.read_csv(csv_path)
            keys = set(zip(existing["symbol"].astype(str), existing["date"].astype(str)))
            frame = frame[~frame.apply(lambda r: (str(r["symbol"]), str(r["date"])) in keys, axis=1)]
        except Exception as exc:
            logger.debug("Could not de-duplicate existing market fundamentals CSV: %s", exc)
    if not frame.empty:
        frame.to_csv(csv_path, mode="a", header=not csv_path.exists() or csv_path.stat().st_size == 0, index=False)

    ok = db.upsert_market_fundamentals(frame if not frame.empty else pd.DataFrame(out_rows, columns=config.MARKET_FUNDAMENTALS_COLUMNS))
    if ok == 0:
        raise RuntimeError(f"Market fundamentals upsert failed for {today.isoformat()}")
    logger.info("Market fundamentals complete for %s: %d row(s)", today.isoformat(), ok)


def upload_day_to_gdrive(trading_date=None):
    if not config.GDRIVE_ENABLED:
        logger.info("GDRIVE_ENABLED is False; skipping Drive upload")
        return
    try:
        from src import gdrive
    except Exception as exc:
        raise RuntimeError(f"Cannot import gdrive module: {exc}")
    today = trading_date or market_calendar.now_ist().date()
    uploaded = gdrive.upload_day(today)
    if not uploaded:
        logger.warning("No files uploaded to Drive for %s", today.isoformat())
    else:
        for name, file_id, status in uploaded:
            logger.info("Drive %s: %s -> %s", status, name, file_id)
