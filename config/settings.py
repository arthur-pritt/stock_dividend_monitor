"Configuration settings for stock dividend monitor"

from pathlib import Path 


# Project root
PROJECT_ROOT = Path(__file__).parent.parent  # config is at root, so go up one

#=======EXTRACT SETTINGS======
#File paths and directories
DATA_DIR = PROJECT_ROOT / 'data'
RAW_SUBDIR = DATA_DIR / 'raw'
STAGING_SUBDIR = DATA_DIR / 'staging'
PROCESSED_SUBDIR = DATA_DIR /'processed'
OUTPUTS_SUBDIR = DATA_DIR /'outputs'
LOGS_SUBDIR = DATA_DIR / 'logs'

# Nasdaq list
RAW_FILENAME = 'nasdaq_screener_list.csv'
RAW_FILEPATH = RAW_SUBDIR / RAW_FILENAME

# Nasdaq Clean List
NASDAQ_LIST_FILENAME = 'nasdaq_stock_list.csv'
NASDAQ_LIST_FILEPATH = RAW_SUBDIR / NASDAQ_LIST_FILENAME

# Stock Price list
DAILY_PRICE_FILENAME = 'daily_stock_price.csv'
DAILY_PRICE_FILEPATH = RAW_SUBDIR / DAILY_PRICE_FILENAME

# Dividend list
DIVIDENDS_FILENAME = 'dividends.csv'
DIVIDENDS_FILEPATH = RAW_SUBDIR / DIVIDENDS_FILENAME

# Earnings list 
EARNINGS_FILENAME = 'earnings.csv'
EARNINGS_FILEPATH = RAW_SUBDIR / EARNINGS_FILENAME

# Historical data list
BACKFILL_FILENAME = 'historical_90days_data.csv'
BACKFILL_FILEPATH = RAW_SUBDIR / BACKFILL_FILENAME


# ===== STAGING FILES =======
STAGING_FILENAME = 'complete_stock_table.csv'
STAGING_FILEPATH = STAGING_SUBDIR / STAGING_FILENAME

# =====TRANSFORMATION FILES =====

        #CLASSIFICATION FILE
CLASSIFICATION_FILENAME = 'stock_daily_segmented.csv'
CLASSIFICATION_FILEPATH = PROCESSED_SUBDIR / CLASSIFICATION_FILENAME

        #CORRUPTED DATA FILE
CORRUPTED_DATA_FILENAME = 'corrupted_data.csv'
CORRUPTED_DATA_FILEPATH = PROCESSED_SUBDIR / CORRUPTED_DATA_FILENAME


       #CACHED DIVIDEND PAYING COMPANIES FILES
CACHED_DIVIDEND_FILENAME = 'dividend_companies.csv'
CACHED_DIVIDEND_FILEPATH = PROCESSED_SUBDIR / CACHED_DIVIDEND_FILENAME

       #CACHED NON DIVIDEND COMPANIES FILES 
CACHED_NON_DIVIDEND_FILENAME = 'non_dividend_companies.csv'
CACHED_NON_DIVIDEND_FILEPATH = PROCESSED_SUBDIR / CACHED_NON_DIVIDEND_FILENAME

       #WATCHLIST_STATUS FILE
WATCHLIST_STATUS_FILENAME = 'watchlist_status.csv'
WATCHLIST_STATUS_FILEPATH = PROCESSED_SUBDIR / WATCHLIST_STATUS_FILENAME

       #CAPITAL_GAIN_FILE

CAPITAL_GAIN_FILENAME = 'capital_gain.csv'
CAPITAL_GAIN_FILEPATH = PROCESSED_SUBDIR / CAPITAL_GAIN_FILENAME


#Columns names
DATA_COLS = {
    "ticker":"ticker",
    "name":"name",
    "valuations":"market_cap"
}

#Internal column names

INTERNAL_COLS={
    "clean_name":"Name_clean",
    "match_score":"match_score",
    "trust":"trust_level"
}

#Patterns

CLEANING_PATTERNS =[
    r',.*$',                                     # Remove everything after a comma
    r'\..*$',                                    # Remove everything after a dot
    r'\b(corporation|corp)\b.*$',                # Remove Corp and everything after
    r'\b(common stock|ordinary shares?)\b',      # Remove share class noise
    r'\b\d+\.?\d*%?\b',                          # Remove numbers/percentages
]

# Standard abbreviations 
CLEANING_REPLACEMENTS = {
    r'\bcompany\b': 'co',
    r'\bincorporation\b': 'inc'
}

# Rules for identifying "Bad" symbols (Master List filter)
SYMBOL_EXCLUSION_REGEX = r'[/-]|\.WS'

# Trust Level Thresholds
THRESHOLDS = {
    "green": 90,
    "yellow": 70
}

# Human-Readable Labels
LABELS = {
    "verified": "Green: Verified",
    "review": "Yellow: Review Needed",
    "unknown": "Red: New/Unknown"
}

# Financial Aggregation Rules
MARKET_CAP_AGG = "max" 