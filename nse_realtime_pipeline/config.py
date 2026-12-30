from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent

DATA_DIR = BASE_DIR / "data"
LOG_DIR = BASE_DIR / "logs"

SYMBOLS = [
    "RELIANCE.NS",
    "TCS.NS",
    "HDFCBANK.NS",
    "ICICIBANK.NS",
    "INFY.NS",
    "BHARTIARTL.NS",
    "SBIN.NS",
    "LICI.NS",
    "ITC.NS",
    "LT.NS",
]

# OHLCV collection defaults to every NSE symbol in India.csv. SYMBOLS is the
# explicit watchlist used for market-depth/fundamentals unless
# FULL_UNIVERSE_EXTENDED_DATA is enabled.
UNIVERSE_ENABLED = True
UNIVERSE_LOCAL_FILE = BASE_DIR / "India.csv"
UNIVERSE_FILE = BASE_DIR.parent / "India.csv"
UNIVERSE_MARKET = "NSE"
UNIVERSE_SUFFIX = ".NS"
FULL_UNIVERSE_EXTENDED_DATA = True

TIMEZONE = "Asia/Kolkata"

MARKET_OPEN_TIME = "09:15"
MARKET_CLOSE_TIME = "15:30"

POLL_INTERVAL_SECONDS = 60

DOWNLOAD_PERIOD = "1d"
DOWNLOAD_INTERVAL = "1m"
DOWNLOAD_GROUP_BY = "ticker"
DOWNLOAD_THREADS = True
DOWNLOAD_TIMEOUT_SECONDS = 30
DOWNLOAD_CHUNK_SIZE = 100
DOWNLOAD_CHUNK_DELAY_SECONDS = 0.25

MAX_FETCH_ATTEMPTS = 3
RETRY_BASE_DELAY_SECONDS = 2.0
RETRY_MAX_DELAY_SECONDS = 30.0

CSV_COLUMNS = [
    "timestamp",
    "symbol",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "ingested_at_ist",
]

LIVE_INTRADAY_ENABLED = True
LIVE_INTRADAY_FILE_NAME = "NSE_Intraday_Live"
LIVE_INTRADAY_DB_TABLE = "ohlcv_live"
LIVE_INTRADAY_COLUMNS = ["timestamp", "symbol", "live_price", "last_traded_qty"]

def live_intraday_csv_name(trading_date):
    return f"{LIVE_INTRADAY_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def live_intraday_parquet_name(trading_date):
    return f"{LIVE_INTRADAY_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

MARKET_DEPTH_ENABLED = True
MARKET_DEPTH_FILE_NAME = "NSE_Stock_MarketDepth"
MARKET_DEPTH_DB_TABLE = "market_depth"
MARKET_DEPTH_INTERVAL_MINUTES = 60

MARKET_DEPTH_COLUMNS = [
    "timestamp",
    "symbol",
    "bid_price",
    "ask_price",
    "bid_qty",
    "ask_qty",
    "last_traded_qty",
    "ingested_at_ist",
]

def market_depth_csv_name(trading_date):
    return f"{MARKET_DEPTH_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def market_depth_parquet_name(trading_date):
    return f"{MARKET_DEPTH_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

STOCK_PERFORMANCE_ENABLED = True
STOCK_PERFORMANCE_FILE_NAME = "NSE_Stock_Performance"
STOCK_PERFORMANCE_DB_TABLE = "stock_performance"
STOCK_PERFORMANCE_CLOSE_HOUR = 15
STOCK_PERFORMANCE_CLOSE_MINUTE = 30

STOCK_PERFORMANCE_COLUMNS = [
    "date",
    "symbol",
    "series",
    "previous_close",
    "open",
    "high",
    "low",
    "close",
    "vwap",
    "week_52_low",
    "week_52_high",
    "change_percent",
    "ingested_at_ist",
]

def stock_performance_csv_name(trading_date):
    return f"{STOCK_PERFORMANCE_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def stock_performance_parquet_name(trading_date):
    return f"{STOCK_PERFORMANCE_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

INSTITUTIONAL_FLOW_ENABLED = True
INSTITUTIONAL_FLOW_FILE_NAME = "NSE_Institutional_Flow"
INSTITUTIONAL_FLOW_DB_TABLE = "institutional_flow"
INSTITUTIONAL_FLOW_CAPTURE_HOUR = 15
INSTITUTIONAL_FLOW_CAPTURE_MINUTE = 45

INSTITUTIONAL_FLOW_COLUMNS = [
    "date",
    "category",
    "gross_buy_value_cr",
    "gross_sell_value_cr",
    "net_value_cr",
    "net_activity",
    "ingested_at_ist",
]

def institutional_flow_csv_name(trading_date):
    return f"{INSTITUTIONAL_FLOW_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def institutional_flow_parquet_name(trading_date):
    return f"{INSTITUTIONAL_FLOW_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

USE_NSEPYTHON = True
NSEPYTHON_DELAY_SECONDS = 1.0

COMBINED_FILES = True
COMBINED_FILE_NAME = "NSE_Stock_Data"

def combined_csv_name(trading_date):
    return f"{COMBINED_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def combined_parquet_name(trading_date):
    return f"{COMBINED_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

REMOVE_LEGACY_FILES = True

DB_ENABLED = True
DB_FILE_NAME = "nse.duckdb"

GDRIVE_ENABLED = True
GDRIVE_FOLDER_ID = "1KA3atOMa_7CezX6RtmiHyyDgKN3vzsss"
GDRIVE_CREDENTIALS_FILE = BASE_DIR.parent / "cred.json"

STATISTICS_ENABLED = True
STATISTICS_FILE_NAME = "NSE_Stock_Statistics"

def statistics_csv_name(trading_date):
    return f"{STATISTICS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def statistics_parquet_name(trading_date):
    return f"{STATISTICS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

FUNDAMENTALS_ENABLED = True
FUNDAMENTALS_FILE_NAME = "NSE_Stock_Fundamentals"
FUNDAMENTALS_DB_TABLE = "stock_fundamentals"

def fundamentals_csv_name(trading_date):
    return f"{FUNDAMENTALS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def fundamentals_parquet_name(trading_date):
    return f"{FUNDAMENTALS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

MARKET_FUNDAMENTALS_ENABLED = True
MARKET_FUNDAMENTALS_FILE_NAME = "NSE_Market_Fundamentals"
MARKET_FUNDAMENTALS_DB_TABLE = "market_fundamentals"
MARKET_FUNDAMENTALS_COLUMNS = [
    "date",
    "symbol",
    "sector",
    "industry",
    "market_cap",
    "pe_ratio",
    "pb_ratio",
    "debt_to_equity",
    "roe",
    "enterprise_value",
    "eps_ttm",
    "dividend_yield",
    "book_value",
    "face_value",
    "ingested_at_ist",
]

def market_fundamentals_csv_name(trading_date):
    return f"{MARKET_FUNDAMENTALS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.csv"

def market_fundamentals_parquet_name(trading_date):
    return f"{MARKET_FUNDAMENTALS_FILE_NAME}_{trading_date.strftime('%d%m%Y')}.parquet"

PARQUET_COMPRESSION = "snappy"

LOG_FILE = LOG_DIR / "pipeline.log"
LOG_MAX_BYTES = 5 * 1024 * 1024
LOG_BACKUP_COUNT = 5

NSE_HOLIDAYS = frozenset()