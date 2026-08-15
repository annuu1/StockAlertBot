import asyncio
import logging
from datetime import datetime
from typing import Optional, Dict, Any, List, Set, Tuple
import aiohttp

from config import (
    IST,
    TELEGRAM_TOKEN,
    TELEGRAM_CHAT_ID,
    APPROACH_TOPIC_ID,
    ENTRY_TOPIC_ID,
    BREACH_TOPIC_ID,
    patch_symbol,
    is_timeframe_allowed
)


class ZoneEngine:
    """Core evaluation engine for Demand and Supply zones in market_zones and demand_zones."""

    def __init__(self, db_client, config_col):
        self.db = db_client
        self.config_col = config_col

    async def send_telegram_message(self, message: str, message_thread_id: Optional[str] = None, chat_id: Optional[str] = None):
        """Sends a Telegram message asynchronously."""
        if not TELEGRAM_TOKEN or not (chat_id or TELEGRAM_CHAT_ID):
            logging.warning("Telegram credentials not configured. Message skipped: %s", message[:50])
            return

        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        payload: Dict[str, Any] = {
            "chat_id": chat_id or TELEGRAM_CHAT_ID,
            "text": message,
            "parse_mode": "Markdown"
        }
        if message_thread_id is not None:
            payload["message_thread_id"] = str(message_thread_id)

        logging.info("Sending Telegram Message: ChatID=%s, ThreadID=%s", payload["chat_id"], message_thread_id)

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, data=payload) as resp:
                    text = await resp.text()
                    if resp.status != 200:
                        logging.error("Telegram API Error (%s): %s", resp.status, text)
        except Exception as e:
            logging.error("Failed to send Telegram message: %s", e)

    async def get_additional_alert_groups(self) -> List[Dict[str, str]]:
        """Loads dynamic secondary alert subscriber groups from config collection."""
        try:
            docs = await self.config_col.find({"key": {"$regex": "^alertGroup"}}).to_list(None)
            groups: Dict[str, Dict[str, str]] = {}
            for d in docs:
                k = d.get("key", "")
                val = d.get("value")
                if not k:
                    continue
                parts = k.split("_", 1)
                base = parts[0]
                suffix = parts[1] if len(parts) > 1 else None
                if base not in groups:
                    groups[base] = {"key": base}
                if suffix is None:
                    groups[base]["chat_id"] = str(val) if val is not None else None
                else:
                    groups[base][suffix] = str(val) if val is not None else None

            result = [g for g in groups.values() if g.get("chat_id")]
            return result
        except Exception as e:
            logging.error("Failed to load additional alert groups: %s", e)
            return []

    async def evaluate_collection(
        self,
        collection_name: str,
        price_data: Dict[str, Dict[str, float]],
        allowed_timeframes: Optional[Set[str]]
    ) -> Dict[str, Any]:
        """
        Evaluates a zone collection (market_zones or demand_zones).
        - Always updates database status for every zone (approaching, entered, breached).
        - Only sends Telegram alerts if the zone timeframe is in allowed_timeframes.
        """
        col = self.db[collection_name]

        # Query fresh zones: freshness > 0 or not marked as breached
        zones = await col.find({
            "$or": [
                {"freshness": {"$gt": 0}},
                {"freshness": {"$exists": False}},
                {"status": {"$ne": "BREACHED"}}
            ]
        }).to_list(None)

        if not zones:
            logging.info("No active/fresh zones found in collection '%s'.", collection_name)
            return {
                "collection": collection_name,
                "total_zones": 0,
                "hot_zones": 0,
                "demand_zones": 0,
                "supply_zones": 0,
                "approaching_alerts": 0,
                "entry_alerts": 0,
                "breaches": 0
            }

        additional_groups = await self.get_additional_alert_groups()
        now_str = datetime.now(IST).isoformat()

        demand_cnt = 0
        supply_cnt = 0
        hot_cnt = 0
        approaching_sent = 0
        entry_sent = 0
        breaches = 0

        for zone in zones:
            symbol_raw = zone.get("ticker") or zone.get("symbol") or ""
            if not symbol_raw:
                continue

            symbol_patched = patch_symbol(symbol_raw)
            zone_type = (zone.get("type") or "Demand").capitalize()
            if zone_type not in ("Demand", "Supply"):
                zone_type = "Demand"

            if zone_type == "Demand":
                demand_cnt += 1
            else:
                supply_cnt += 1

            zone_id = zone.get("zone_id") or zone.get("id") or str(zone.get("_id"))
            timeframe_raw = zone.get("timeframe") or (zone.get("timeframes", ["days/1"])[0] if zone.get("timeframes") else "days/1")
            proximal = zone.get("proximal_line")
            distal = zone.get("distal_line")

            # Look up intraday stock prices
            prices = price_data.get(symbol_raw) or price_data.get(symbol_patched)
            if not prices or proximal is None or distal is None:
                continue

            if not isinstance(proximal, (int, float)) or not isinstance(distal, (int, float)):
                continue

            low_price = prices.get("low")
            high_price = prices.get("high")
            ltp_price = prices.get("ltp")

            # Check if Telegram alert is allowed for this zone timeframe
            can_send_telegram = is_timeframe_allowed(timeframe_raw, allowed_timeframes)

            zone_alert_sent = zone.get("zone_alert_sent", False)
            zone_entry_sent = zone.get("zone_entry_sent", False)
            current_status = zone.get("status", "ACTIVE")

            # ==========================================
            # 1. DEMAND ZONE EVALUATION
            # ==========================================
            if zone_type == "Demand":
                if low_price is None:
                    low_price = ltp_price
                if low_price is None or proximal <= distal:
                    continue

                dist_pct = (low_price - proximal) / proximal
                abs_dist_pct = abs(dist_pct)
                is_hot = (abs_dist_pct <= 0.08) or (low_price <= proximal)
                if not is_hot:
                    continue

                hot_cnt += 1

                # Approaching Demand Zone (Price approaching from above within 3%)
                if not zone_alert_sent and 0 < dist_pct <= 0.03:
                    msg = f"📶 *{symbol_raw}* - *Approaching Demand Zone*\n ----------- \nTF: `{timeframe_raw}`\nProximal: ₹{proximal:.2f}\nDay Low: ₹{low_price:.2f}\n"
                    
                    # Always update DB status
                    await col.update_one(
                        {"_id": zone["_id"]},
                        {"$set": {"zone_alert_sent": True, "zone_alert_time": now_str, "status": "APPROACHING"}}
                    )

                    # Send Telegram ONLY if timeframe is allowed
                    if can_send_telegram:
                        await self.send_telegram_message(msg, APPROACH_TOPIC_ID)
                        for grp in additional_groups:
                            thread_id = grp.get("approach") or APPROACH_TOPIC_ID
                            await self.send_telegram_message(msg, thread_id, chat_id=grp.get("chat_id"))
                        approaching_sent += 1
                        logging.info("Sent Demand Approaching Alert for %s (TF: %s)", symbol_raw, timeframe_raw)
                    else:
                        logging.info("Updated DB Approaching for %s (TF: %s) [Telegram skipped: Timeframe disallowed]", symbol_raw, timeframe_raw)

                # Demand Zone Entry (Price touches or dips below proximal line)
                if not zone_entry_sent and low_price <= proximal:
                    msg = f"🎯 *{symbol_raw}* Demand Zone Entry!\n ----------- \nTF: `{timeframe_raw}`\nProximal: ₹{proximal:.2f}\nDay Low: ₹{low_price:.2f}\n"

                    # Always update DB status
                    await col.update_one(
                        {"_id": zone["_id"]},
                        {"$set": {"zone_entry_sent": True, "zone_entry_time": now_str, "status": "ENTERED"}}
                    )

                    # Send Telegram ONLY if timeframe is allowed
                    if can_send_telegram:
                        await self.send_telegram_message(msg, ENTRY_TOPIC_ID)
                        for grp in additional_groups:
                            thread_id = grp.get("entry") or ENTRY_TOPIC_ID
                            await self.send_telegram_message(msg, thread_id, chat_id=grp.get("chat_id"))
                        entry_sent += 1
                        logging.info("Sent Demand Entry Alert for %s (TF: %s)", symbol_raw, timeframe_raw)
                    else:
                        logging.info("Updated DB Entry for %s (TF: %s) [Telegram skipped: Timeframe disallowed]", symbol_raw, timeframe_raw)

                # Demand Zone Breach (Price drops below distal line)
                if low_price < distal and current_status != "BREACHED":
                    await col.update_one(
                        {"_id": zone["_id"]},
                        {"$set": {"freshness": 0, "trade_score": 0, "zone_breach_time": now_str, "status": "BREACHED"}}
                    )
                    breaches += 1
                    logging.info("Marked Demand Zone as BREACHED: %s (TF: %s)", symbol_raw, timeframe_raw)

            # ==========================================
            # 2. SUPPLY ZONE EVALUATION
            # ==========================================
            else:
                if high_price is None:
                    high_price = ltp_price
                if high_price is None or proximal >= distal:
                    continue

                dist_pct = (proximal - high_price) / proximal
                abs_dist_pct = abs(dist_pct)
                is_hot = (abs_dist_pct <= 0.08) or (high_price >= proximal)
                if not is_hot:
                    continue

                hot_cnt += 1

                # Approaching Supply Zone (Price approaching from below within 3%)
                if not zone_alert_sent and 0 < dist_pct <= 0.03:
                    msg = f"📶 *{symbol_raw}* - *Approaching Supply Zone*\n ----------- \nTF: `{timeframe_raw}`\nProximal: ₹{proximal:.2f}\nDay High: ₹{high_price:.2f}\n"

                    # Always update DB status
                    await col.update_one(
                        {"_id": zone["_id"]},
                        {"$set": {"zone_alert_sent": True, "zone_alert_time": now_str, "status": "APPROACHING"}}
                    )

                    # Send Telegram ONLY if timeframe is allowed
                    if can_send_telegram:
                        await self.send_telegram_message(msg, APPROACH_TOPIC_ID)
                        for grp in additional_groups:
                            thread_id = grp.get("approach") or APPROACH_TOPIC_ID
                            await self.send_telegram_message(msg, thread_id, chat_id=grp.get("chat_id"))
                        approaching_sent += 1
                        logging.info("Sent Supply Approaching Alert for %s (TF: %s)", symbol_raw, timeframe_raw)
                    else:
                        logging.info("Updated DB Approaching for %s (TF: %s) [Telegram skipped: Timeframe disallowed]", symbol_raw, timeframe_raw)

                # Supply Zone Entry (Price touches or rises above proximal line)
                if not zone_entry_sent and high_price >= proximal:
                    msg = f"🎯 *{symbol_raw}* Supply Zone Entry!\n ----------- \nTF: `{timeframe_raw}`\nProximal: ₹{proximal:.2f}\nDay High: ₹{high_price:.2f}\n"

                    # Always update DB status
                    await col.update_one(
                        {"_id": zone["_id"]},
                        {"$set": {"zone_entry_sent": True, "zone_entry_time": now_str, "status": "ENTERED"}}
                    )

                    # Send Telegram ONLY if timeframe is allowed
                    if can_send_telegram:
                        await self.send_telegram_message(msg, ENTRY_TOPIC_ID)
                        for grp in additional_groups:
                            thread_id = grp.get("entry") or ENTRY_TOPIC_ID
                            await self.send_telegram_message(msg, thread_id, chat_id=grp.get("chat_id"))
                        entry_sent += 1
                        logging.info("Sent Supply Entry Alert for %s (TF: %s)", symbol_raw, timeframe_raw)
                    else:
                        logging.info("Updated DB Entry for %s (TF: %s) [Telegram skipped: Timeframe disallowed]", symbol_raw, timeframe_raw)

                # Supply Zone Breach (Price rises above distal line)
                if high_price > distal and current_status != "BREACHED":
                    await col.update_one(
                        {"_id": zone["_id"]},
                        {"$set": {"freshness": 0, "trade_score": 0, "zone_breach_time": now_str, "status": "BREACHED"}}
                    )
                    breaches += 1
                    logging.info("Marked Supply Zone as BREACHED: %s (TF: %s)", symbol_raw, timeframe_raw)

        return {
            "collection": collection_name,
            "total_zones": len(zones),
            "demand_zones": demand_cnt,
            "supply_zones": supply_cnt,
            "hot_zones": hot_cnt,
            "approaching_alerts": approaching_sent,
            "entry_alerts": entry_sent,
            "breaches": breaches
        }
