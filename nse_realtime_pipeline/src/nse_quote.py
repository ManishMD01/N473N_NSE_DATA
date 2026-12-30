import time
from datetime import datetime

from zoneinfo import ZoneInfo

import config

try:
    from nsepython import nse_eq, nse_fiidii
except Exception:
    nse_eq = None
    nse_fiidii = None

IST = ZoneInfo("Asia/Kolkata")


def _symbol_to_nse(symbol):
    """Convert 'RELIANCE.NS' -> 'RELIANCE' for NSEIndia lookup."""
    if symbol.endswith(".NS"):
        return symbol[:-3]
    return symbol


def fetch_quote(symbol, logger):
    """Fetch bid/ask/qty snapshot for a single symbol via NSEPython.

    Returns a dict with keys bid_price, ask_price, bid_qty, ask_qty,
    last_traded_qty, trade_time_ist, or None on failure.
    """
    if nse_eq is None:
        logger.warning("NSEPython not available; cannot fetch quote for %s", symbol)
        return None

    nse_symbol = _symbol_to_nse(symbol)
    try:
        data = nse_eq(nse_symbol)
        if not data or not isinstance(data, dict):
            logger.warning("NSEPython returned no data for %s", symbol)
            return None

        order_book = {}
        raw = data.get("_raw", {})
        equity_rows = raw.get("equityResponse", []) if isinstance(raw, dict) else []
        if equity_rows and isinstance(equity_rows[0], dict):
            order_book = equity_rows[0].get("orderBook", {}) or {}

        price_info = equity_rows[0].get("priceInfo", {}) if equity_rows and isinstance(equity_rows[0], dict) else {}
        trade_info = data.get("tradeInfo", {}) or {}
        market_depth = trade_info.get("marketDeptOrderBook", {}) or {}
        bids = market_depth.get("bid", []) or []
        asks = market_depth.get("ask", []) or []
        best_bid = bids[0] if bids and isinstance(bids[0], dict) else {}
        best_ask = asks[0] if asks and isinstance(asks[0], dict) else {}

        def first_value(*values):
            return next((value for value in values if value is not None), None)

        def positive_float(value):
            if value is None:
                return None
            try:
                number = float(value)
            except (TypeError, ValueError):
                return None
            return number if number > 0 else None

        buy_price1 = first_value(
            order_book.get("buyPrice1"),
            data.get("buyPrice1"),
            best_bid.get("price"),
        )
        sell_price1 = first_value(
            order_book.get("sellPrice1"),
            data.get("sellPrice1"),
            best_ask.get("price"),
        )
        buy_qty1 = first_value(
            order_book.get("buyQuantity1"),
            data.get("buyQuantity1"),
            best_bid.get("quantity"),
        )
        sell_qty1 = first_value(
            order_book.get("sellQuantity1"),
            data.get("sellQuantity1"),
            best_ask.get("quantity"),
        )
        last_qty = first_value(
            trade_info.get("quantitytraded"),
            trade_info.get("totalTradedVolume"),
            data.get("quantityTraded"),
            data.get("totalTradedVolume"),
        )
        last_price = first_value(
            price_info.get("lastPrice"),
            trade_info.get("lastTradedPrice"),
            data.get("lastPrice"),
        )

        trade_time_ist = None
        last_traded_time = trade_info.get("lastTradedTime") or trade_info.get(
            "last_traded_time"
        )
        if last_traded_time:
            try:
                trade_date = datetime.now(IST).date()
                trade_time_ist = datetime.combine(
                    trade_date,
                    datetime.strptime(str(last_traded_time), "%H:%M:%S").time(),
                    tzinfo=IST,
                )
            except Exception:
                trade_time_ist = None

        buy_price1 = positive_float(buy_price1)
        sell_price1 = positive_float(sell_price1)
        buy_qty1 = positive_float(buy_qty1)
        sell_qty1 = positive_float(sell_qty1)
        if all(value is None for value in (buy_price1, sell_price1, buy_qty1, sell_qty1)):
            logger.warning("NSEPython returned no order-book values for %s", symbol)
            return None

        return {
            "symbol": symbol,
            "bid_price": buy_price1,
            "ask_price": sell_price1,
            "bid_qty": buy_qty1,
            "ask_qty": sell_qty1,
            "last_traded_qty": float(last_qty) if last_qty is not None else None,
            "live_price": positive_float(last_price),
            "trade_time_ist": trade_time_ist.isoformat() if trade_time_ist else None,
        }
    except Exception as exc:
        logger.error("NSEPython quote failed for %s: %s", symbol, exc)
        return None


def fetch_all_quotes(symbols, logger):
    """Fetch quotes for all symbols with a small delay between requests."""
    results = {}
    for i, symbol in enumerate(symbols):
        if i > 0:
            time.sleep(config.NSEPYTHON_DELAY_SECONDS)
        quote = fetch_quote(symbol, logger)
        if quote is not None:
            results[symbol] = quote
    return results


def _pick(d, paths, default=None):
    """Return the first non-None value found at any dotted key path."""
    if not isinstance(d, dict):
        return default
    for path in paths:
        cur = d
        ok = True
        for key in path:
            if not isinstance(cur, dict) or key not in cur:
                ok = False
                break
            cur = cur[key]
        if ok and cur is not None:
            return cur
    return default


def _equity_row(data):
    """Best-effort extraction of the equity row from an nse_eq payload."""
    if not isinstance(data, dict):
        return {}
    row = {}
    raw = data.get("_raw", {})
    if isinstance(raw, dict):
        equity_rows = raw.get("equityResponse", [])
        if equity_rows and isinstance(equity_rows[0], dict):
            row = equity_rows[0]
    # Also allow top-level keys to shadow/merge.
    for key in ("priceInfo", "securityInfo", "metaData", "metadata", "tradeInfo"):
        if key in data and isinstance(data[key], dict):
            row.setdefault(key, data[key])
    return row


def _positive_float(value):
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number


def fetch_stock_performance(symbol, logger):
    """Fetch end-of-day stock performance snapshot for a single symbol.

    Returns a dict with keys date, symbol, series, previous_close, open, high,
    low, close, vwap, week_52_low, week_52_high, change_percent, or None on
    failure.
    """
    if nse_eq is None:
        logger.warning("NSEPython not available; cannot fetch performance for %s", symbol)
        return None

    nse_symbol = _symbol_to_nse(symbol)
    trade_date = datetime.now(IST).date().isoformat()
    try:
        data = nse_eq(nse_symbol)
        if not data or not isinstance(data, dict):
            logger.warning("NSEPython returned no data for %s", symbol)
            return None

        row = _equity_row(data)
        price_info = row.get("priceInfo", {}) if isinstance(row.get("priceInfo"), dict) else {}
        security_info = row.get("securityInfo", {}) if isinstance(row.get("securityInfo"), dict) else {}
        meta = row.get("metaData", row.get("metadata", {})) if isinstance(row.get("metaData", row.get("metadata", {})), dict) else {}

        series = _pick(row, [["securityInfo", "series"], ["secInfo", "series"], ["series"]])
        previous_close = _pick(
            row, [["priceInfo", "previousClose"], ["previousClose"], ["meta", "previousClose"]],
        )
        open_price = _pick(row, [["priceInfo", "open"], ["open"]])
        high = _pick(
            row,
            [["priceInfo", "intraDayHighLow", "max"], ["priceInfo", "high"], ["high"]],
        )
        low = _pick(
            row,
            [["priceInfo", "intraDayHighLow", "min"], ["priceInfo", "low"], ["low"]],
        )
        close = _pick(
            row,
            [["priceInfo", "lastPrice"], ["priceInfo", "close"], ["last"], ["close"]],
        )
        vwap = _pick(row, [["priceInfo", "vwap"], ["priceInfo", "averagePrice"], ["vwap"]])
        week_52_low = _pick(
            row,
            [
                ["priceInfo", "weekHighLow", "min"],
                ["priceInfo", "weekLow"],
                ["week52Low"],
                ["yearLow"],
            ],
        )
        week_52_high = _pick(
            row,
            [
                ["priceInfo", "weekHighLow", "max"],
                ["priceInfo", "weekHigh"],
                ["week52High"],
                ["yearHigh"],
            ],
        )
        change_percent = _pick(
            row, [["priceInfo", "pChange"], ["pChange"], ["meta", "pChange"]],
        )

        previous_close = _positive_float(previous_close)
        open_price = _positive_float(open_price)
        high = _positive_float(high)
        low = _positive_float(low)
        close = _positive_float(close)
        vwap = _positive_float(vwap)
        week_52_low = _positive_float(week_52_low)
        week_52_high = _positive_float(week_52_high)
        change_percent = _positive_float(change_percent)

        if all(
            value is None
            for value in (previous_close, open_price, high, low, close)
        ):
            logger.warning("NSEPython returned no price values for %s", symbol)
            return None

        return {
            "date": trade_date,
            "symbol": symbol,
            "series": series,
            "previous_close": previous_close,
            "open": open_price,
            "high": high,
            "low": low,
            "close": close,
            "vwap": vwap,
            "week_52_low": week_52_low,
            "week_52_high": week_52_high,
            "change_percent": change_percent,
        }
    except Exception as exc:
        logger.error("NSEPython performance fetch failed for %s: %s", symbol, exc)
        return None


def fetch_all_stock_performance(symbols, logger):
    """Fetch end-of-day performance snapshots for all symbols."""
    results = {}
    for i, symbol in enumerate(symbols):
        if i > 0:
            time.sleep(config.NSEPYTHON_DELAY_SECONDS)
        perf = fetch_stock_performance(symbol, logger)
        if perf is not None:
            results[symbol] = perf
    return results


def _net_activity_label(net_value):
    if net_value is None:
        return None
    try:
        nv = float(net_value)
    except (TypeError, ValueError):
        return None
    if nv > 0:
        return "Net Buy"
    if nv < 0:
        return "Net Sell"
    return "Flat"


def fetch_institutional_flow(logger):
    """Fetch FII/DII institutional buy/sell flow for the current trading day.

    Returns a list of dicts with keys date, category, gross_buy_value_cr,
    gross_sell_value_cr, net_value_cr, net_activity, or None on failure.
    """
    if nse_fiidii is None:
        logger.warning("NSEPython nse_fiidii not available; cannot fetch institutional flow")
        return None

    trade_date = datetime.now(IST).date().isoformat()
    try:
        payload = nse_fiidii()
        if payload is None:
            logger.warning("NSEPython returned no institutional flow data")
            return None

        rows = payload
        if hasattr(payload, "to_dict"):
            rows = payload.to_dict(orient="records")
        if not isinstance(rows, list):
            logger.warning("NSEPython institutional flow payload is not a list")
            return None

        results = []
        combined_buy = 0.0
        combined_sell = 0.0
        combined_net = 0.0
        for item in rows:
            if not isinstance(item, dict):
                continue
            category = item.get("category")
            buy_value = _positive_float(item.get("buyValue"))
            sell_value = _positive_float(item.get("sellValue"))
            net_value = _positive_float(item.get("netValue"))
            if category is None and buy_value is None and sell_value is None:
                continue
            if buy_value is not None:
                combined_buy += buy_value
            if sell_value is not None:
                combined_sell += sell_value
            if net_value is not None:
                combined_net += net_value
            results.append({
                "date": trade_date,
                "category": category,
                "gross_buy_value_cr": buy_value,
                "gross_sell_value_cr": sell_value,
                "net_value_cr": net_value,
                "net_activity": _net_activity_label(net_value),
            })
        combined_net_activity = _net_activity_label(combined_net)
        results.append({
            "date": trade_date,
            "category": "Combined Institutional Flow",
            "gross_buy_value_cr": combined_buy if combined_buy else None,
            "gross_sell_value_cr": combined_sell if combined_sell else None,
            "net_value_cr": combined_net if combined_net else None,
            "net_activity": combined_net_activity,
        })
        return results
    except Exception as exc:
        logger.error("NSEPython institutional flow fetch failed: %s", exc)
        return None
