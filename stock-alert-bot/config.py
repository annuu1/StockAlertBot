import os
import logging
from datetime import datetime
from typing import Optional, Set, Any, Tuple
import pytz
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Environment variables
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
MONGO_URI = os.getenv("MONGODB_URI")
FORCE_RUN = os.getenv("FORCE_RUN", "false").lower() in ("true", "1", "yes")

# Define Telegram Topic IDs for different alert types
APPROACH_TOPIC_ID = os.getenv("APPROACH_TOPIC_ID", "4")
ENTRY_TOPIC_ID = os.getenv("ENTRY_TOPIC_ID", "5")
BREACH_TOPIC_ID = os.getenv("BREACH_TOPIC_ID", "6")

IST = pytz.timezone("Asia/Kolkata")


def patch_symbol(symbol: str) -> str:
    """Appends '.NS' if no exchange suffix found (assumes NSE by default)."""
    if not symbol:
        return ""
    if '.' not in symbol:
        return symbol + '.NS'
    return symbol


def parse_timestamp_to_ist(val: Any) -> Optional[datetime]:
    """Parses various timestamp formats (datetime, ISO string, epoch) to IST datetime."""
    if val is None:
        return None
    if isinstance(val, datetime):
        if val.tzinfo is None:
            return pytz.utc.localize(val).astimezone(IST)
        return val.astimezone(IST)
    if isinstance(val, (int, float)):
        if val > 1e11:
            val = val / 1000.0
        return datetime.fromtimestamp(val, tz=pytz.utc).astimezone(IST)
    if isinstance(val, str):
        try:
            dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                return pytz.utc.localize(dt).astimezone(IST)
            return dt.astimezone(IST)
        except Exception:
            pass
    return None


def normalize_timeframe(tf: str) -> str:
    """Normalizes timeframe strings (e.g., 'days/1' -> 'days/1', '1d' -> 'days/1', 'weeks/1' -> 'weeks/1', 'months/6' -> 'months/6')."""
    if not tf:
        return ""
    tf_clean = tf.strip().lower()
    mapping = {
        "1d": "days/1",
        "day": "days/1",
        "daily": "days/1",
        "days/1": "days/1",
        "1wk": "weeks/1",
        "1w": "weeks/1",
        "week": "weeks/1",
        "weekly": "weeks/1",
        "weeks/1": "weeks/1",
        "1mo": "months/1",
        "month": "months/1",
        "monthly": "months/1",
        "months/1": "months/1",
        "6mo": "months/6",
        "6m": "months/6",
        "months/6": "months/6",
        "75m": "75m",
        "15m": "15m",
        "60m": "60m",
        "125m": "125m"
    }
    return mapping.get(tf_clean, tf_clean)


async def get_allowed_alert_timeframes(config_collection) -> Tuple[Optional[Set[str]], str]:
    """
    Fetches comma-separated allowed timeframes from config collection.
    Looks for keys: allowed_alert_timeframes, alert_timeframes, market_zone_alert_timeframes, allowedTimeframes.
    Returns (set_of_normalized_allowed_timeframes, raw_config_str).
    If no config key exists, defaults to the timeframes present in market_zones ("days/1, weeks/1, months/6").
    """
    target_keys = [
        "allowed_alert_timeframes",
        "alert_timeframes",
        "market_zone_alert_timeframes",
        "allowedTimeframes",
        "alert_timeframes_market_zones"
    ]
    try:
        doc = await config_collection.find_one({"key": {"$in": target_keys}})
        if not doc:
            doc = await config_collection.find_one({"key": {"$regex": "timeframe", "$options": "i"}})

        if doc and doc.get("value"):
            raw_val = str(doc.get("value"))
            parts = [p.strip() for p in raw_val.split(",") if p.strip()]
            normalized_set = set()
            for p in parts:
                norm = normalize_timeframe(p)
                normalized_set.add(norm)
                normalized_set.add(p.lower())
            logging.info("Loaded allowed alert timeframes from config: %s -> %s", raw_val, normalized_set)
            return normalized_set, raw_val
    except Exception as e:
        logging.warning("Error fetching allowed alert timeframes from config: %s", e)

    default_str = "days/1, weeks/1, months/6"
    default_set = {"days/1", "weeks/1", "months/6", "1d", "1wk", "6mo", "daily", "weekly"}
    logging.info("Defaulting allowed alert timeframes to market_zones standard: %s", default_str)
    return default_set, default_str


def is_timeframe_allowed(tf: str, allowed_set: Optional[Set[str]]) -> bool:
    """Checks if a given timeframe string is allowed for Telegram alert dispatching."""
    if allowed_set is None:
        return True
    if not tf:
        return True
    tf_clean = tf.strip().lower()
    norm = normalize_timeframe(tf_clean)
    return norm in allowed_set or tf_clean in allowed_set
