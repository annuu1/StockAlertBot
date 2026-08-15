import asyncio
import os
import logging
from datetime import datetime, time
from typing import Optional, Dict, Any, List
import pytz
from motor.motor_asyncio import AsyncIOMotorClient

from config import (
    IST,
    MONGO_URI,
    FORCE_RUN,
    TELEGRAM_CHAT_ID,
    get_allowed_alert_timeframes
)
from price_service import PriceService
from zone_engine import ZoneEngine
from stats_tracker import StatsTracker

logging.info(
    "LTS Stock Alert Bot Loaded: TELEGRAM_CHAT_ID=%s, MONGO_URI=%s, FORCE_RUN=%s",
    TELEGRAM_CHAT_ID,
    (MONGO_URI.split("@")[-1] if "@" in MONGO_URI else MONGO_URI) if MONGO_URI else "Not set",
    FORCE_RUN
)


async def check_zones() -> Dict[str, Any]:
    """
    Main LTS execution pipeline:
    1. Checks market hours (Mon-Fri 9:15 AM - 3:30 PM IST or FORCE_RUN)
    2. Loads allowed alert timeframes from config collection
    3. Queries market_zones (Supply & Demand) and demand_zones
    4. Fetches intraday price data (High & Low) via PriceService
    5. Evaluates zones via ZoneEngine:
       - Always updates DB status (Approaching, Entered, Breached)
       - Only sends Telegram alerts if timeframe is allowed in config
    6. Returns execution summary
    """
    now = datetime.now(IST)
    start_time = datetime.now(IST)

    # 1. Check market hours
    is_weekend = now.weekday() >= 5  # 5=Saturday, 6=Sunday
    is_outside_hours = now.time() < time(9, 15) or now.time() > time(15, 30)

    if (is_weekend or is_outside_hours) and not FORCE_RUN:
        logging.info("Outside market hours (Mon-Fri 9:15 AM - 3:30 PM IST), skipping. (FORCE_RUN=false)")
        return {
            "status": "SKIPPED_MARKET_CLOSED",
            "message": "Outside market hours",
            "duration_seconds": 0
        }

    if not MONGO_URI:
        logging.error("MONGODB_URI is missing in environment.")
        return {"status": "FAILED", "duration_seconds": 0}

    client = AsyncIOMotorClient(MONGO_URI)
    db = client["stock_zones"]

    try:
        config_col = db["config"]
        stats_col = db["stats"]
        symbols_col = db["symbols"]

        # 2. Fetch allowed alert timeframes from config collection
        allowed_timeframes_set, allowed_tf_str = await get_allowed_alert_timeframes(config_col)

        # 3. Gather active tickers across market_zones and demand_zones
        mz_cursor = db["market_zones"].find(
            {"$or": [{"freshness": {"$gt": 0}}, {"freshness": {"$exists": False}}, {"status": {"$ne": "BREACHED"}}]},
            {"ticker": 1, "symbol": 1}
        )
        dz_cursor = db["demand_zones"].find(
            {"freshness": {"$gt": 1.5}},
            {"ticker": 1, "symbol": 1}
        )

        tickers_set = set()
        async for doc in mz_cursor:
            t = doc.get("ticker") or doc.get("symbol")
            if t:
                tickers_set.add(t)

        async for doc in dz_cursor:
            t = doc.get("ticker") or doc.get("symbol")
            if t:
                tickers_set.add(t)

        tickers = list(tickers_set)
        logging.info("Total unique active symbols across collections: %d", len(tickers))

        if not tickers:
            logging.info("No active tickers found to monitor.")
            return {
                "status": "SUCCESS",
                "message": "No active tickers found",
                "total_zones": 0,
                "duration_seconds": (datetime.now(IST) - start_time).total_seconds()
            }

        # 4. Fetch price data (High & Low) using PriceService
        price_data, data_source_used, price_dt, price_age_minutes = await PriceService.get_prices(
            symbols_col, stats_col, config_col, tickers
        )

        # 5. Evaluate zones via ZoneEngine
        engine = ZoneEngine(db, config_col)

        # Evaluate market_zones collection
        mz_res = await engine.evaluate_collection("market_zones", price_data, allowed_timeframes_set)

        # Evaluate demand_zones collection (for backward compatibility)
        dz_res = await engine.evaluate_collection("demand_zones", price_data, allowed_timeframes_set)

        execution_duration = (datetime.now(IST) - start_time).total_seconds()

        total_evaluated_zones = mz_res["total_zones"] + dz_res["total_zones"]
        total_hot_zones = mz_res["hot_zones"] + dz_res["hot_zones"]
        total_demand_zones = mz_res["demand_zones"] + dz_res["demand_zones"]
        total_supply_zones = mz_res["supply_zones"] + dz_res["supply_zones"]
        total_approaching_alerts = mz_res["approaching_alerts"] + dz_res["approaching_alerts"]
        total_entry_alerts = mz_res["entry_alerts"] + dz_res["entry_alerts"]
        total_breaches = mz_res["breaches"] + dz_res["breaches"]

        logging.info(
            "LTS Zone Check Completed in %.2fs. Total: %d, Demand: %d, Supply: %d, Hot: %d, Approach Alerts: %d, Entry Alerts: %d, Breaches: %d",
            execution_duration, total_evaluated_zones, total_demand_zones, total_supply_zones, total_hot_zones,
            total_approaching_alerts, total_entry_alerts, total_breaches
        )

        summary = {
            "status": "SUCCESS",
            "duration_seconds": round(execution_duration, 2),
            "data_source_used": data_source_used,
            "price_last_update": price_dt.isoformat() if price_dt else None,
            "price_age_minutes": round(price_age_minutes, 2) if price_age_minutes is not None else None,
            "total_zones": total_evaluated_zones,
            "unique_symbols_count": len(tickers),
            "hot_zones_count": total_hot_zones,
            "demand_zones_count": total_demand_zones,
            "supply_zones_count": total_supply_zones,
            "approaching_alerts_sent": total_approaching_alerts,
            "entry_alerts_sent": total_entry_alerts,
            "breaches_count": total_breaches,
            "allowed_timeframes_str": allowed_tf_str
        }

        # 6. Save execution stats into MongoDB stats collection
        stats_tracker = StatsTracker(stats_col)
        await stats_tracker.save_execution_stats(summary)

        return summary

    finally:
        client.close()


async def main():
    summary: Dict[str, Any] = {}
    error_msg: Optional[str] = None
    try:
        summary = await check_zones()
    except Exception as e:
        error_msg = str(e)
        logging.error("Error in LTS stock alert bot main execution: %s", e, exc_info=True)
        if MONGO_URI:
            try:
                client = AsyncIOMotorClient(MONGO_URI)
                stats_col = client["stock_zones"]["stats"]
                stats_tracker = StatsTracker(stats_col)
                await stats_tracker.save_execution_stats(summary, error_msg)
                client.close()
            except Exception:
                pass


if __name__ == "__main__":
    asyncio.run(main())
