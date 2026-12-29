import time

import config

try:
    from nsepython import nse_eq
except Exception:
    nse_eq = None


def _symbol_to_nse(symbol):
    """Convert 'RELIANCE.NS' -> 'RELIANCE' for NSEIndia lookup."""
    if symbol.endswith(".NS"):
        return symbol[:-3]
    return symbol


def fetch_quote(symbol, logger):
    """Fetch bid/ask/qty snapshot for a single symbol via NSEPython.

    Returns a dict with keys bid_price, ask_price, bid_qty, ask_qty,
    last_traded_qty, or None on failure.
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
