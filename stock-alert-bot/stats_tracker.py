import logging
from datetime import datetime
from typing import Dict, Any, Optional

from config import IST


class StatsTracker:
    """Utility class to track and persist stock alert bot execution metrics into MongoDB stats collection."""

    def __init__(self, stats_collection):
        self.stats_col = stats_collection

    async def save_execution_stats(self, summary: Dict[str, Any], error_msg: Optional[str] = None):
        """Updates or upserts the execution stats document in the MongoDB stats collection."""
        now = datetime.now(IST)
        try:
            stat_payload = {
                "key": "stock_alert_bot_stats",
                "name": "Stock Alert Bot Execution Stats (LTS)",
                "last_run_time": now,
                "last_run_iso": now.isoformat(),
                "execution_duration_seconds": summary.get("duration_seconds", 0),
                "data_source_used": summary.get("data_source_used", "unknown"),
                "price_last_update": summary.get("price_last_update"),
                "price_age_minutes": summary.get("price_age_minutes"),
                "total_fresh_zones_evaluated": summary.get("total_zones", 0),
                "unique_symbols_monitored": summary.get("unique_symbols_count", 0),
                "hot_zones_evaluated": summary.get("hot_zones_count", 0),
                "demand_zones_evaluated": summary.get("demand_zones_count", 0),
                "supply_zones_evaluated": summary.get("supply_zones_count", 0),
                "approaching_alerts_sent": summary.get("approaching_alerts_sent", 0),
                "entry_alerts_sent": summary.get("entry_alerts_sent", 0),
                "breaches_recorded": summary.get("breaches_count", 0),
                "allowed_timeframes_configured": summary.get("allowed_timeframes_str", "ALL"),
                "status": summary.get("status", "SUCCESS" if not error_msg else "FAILED"),
                "error": error_msg,
                "updated_at": now
            }
            await self.stats_col.update_one(
                {"key": "stock_alert_bot_stats"},
                {"$set": stat_payload},
                upsert=True
            )
            logging.info("Successfully updated execution stats in stats collection.")
        except Exception as e:
            logging.error("Failed to write execution stats to stats collection: %s", e)
