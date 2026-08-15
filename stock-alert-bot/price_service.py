import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import Optional, Dict, Any, List, Tuple
import pytz
import yfinance as yf

from config import IST, patch_symbol, parse_timestamp_to_ist


class PriceService:
    """Service to manage multi-source stock price retrieval with cache freshness checking."""

    @staticmethod
    async def get_price_last_update(stats_col, symbols_col, config_col) -> Tuple[Optional[datetime], Optional[float]]:
        """
        Checks stats, config, and symbols collections for the latest price update time.
        Returns (price_last_update_dt_ist, age_in_minutes).
        """
        now = datetime.now(IST)
        last_update_dt: Optional[datetime] = None

        # 1. Check config collection for price_last_update
        try:
            cfg_doc = await config_col.find_one({"key": "price_last_update"})
            if cfg_doc:
                raw_val = cfg_doc.get("value") or cfg_doc.get("updatedAt")
                last_update_dt = parse_timestamp_to_ist(raw_val)
                if last_update_dt:
                    logging.info("Found price_last_update from config collection: %s", last_update_dt)
        except Exception as e:
            logging.warning("Could not fetch price_last_update from config collection: %s", e)

        # 2. Check stats collection for price_last_update
        if not last_update_dt:
            try:
                stats_doc = await stats_col.find_one({
                    "$or": [
                        {"key": "price_last_update"},
                        {"price_last_update": {"$exists": True}},
                        {"name": "price_last_update"}
                    ]
                })
                if stats_doc:
                    raw_val = stats_doc.get("value") or stats_doc.get("price_last_update") or stats_doc.get("updatedAt")
                    last_update_dt = parse_timestamp_to_ist(raw_val)
                    if last_update_dt:
                        logging.info("Found price_last_update from stats collection: %s", last_update_dt)
            except Exception as e:
                logging.warning("Could not fetch price_last_update from stats collection: %s", e)

        # 3. Fallback: check latest updated_at in symbols collection
        if not last_update_dt:
            try:
                latest_sym = await symbols_col.find_one(sort=[("updated_at", -1)])
                if latest_sym:
                    raw_sym_val = latest_sym.get("updated_at") or latest_sym.get("last_updated")
                    last_update_dt = parse_timestamp_to_ist(raw_sym_val)
                    if last_update_dt:
                        logging.info("Found latest symbol update timestamp from symbols collection: %s", last_update_dt)
            except Exception as e:
                logging.warning("Could not fetch latest timestamp from symbols collection: %s", e)

        if last_update_dt:
            age_minutes = (now - last_update_dt).total_seconds() / 60.0
            return last_update_dt, age_minutes

        return None, None

    @staticmethod
    async def fetch_prices_from_symbols(symbols_col, tickers: List[str]) -> Dict[str, Dict[str, float]]:
        """Fetches High, Low, and LTP for tickers from the MongoDB symbols collection."""
        raw_tickers = [t.replace(".NS", "") for t in tickers]
        symbol_filter = list(set(tickers + raw_tickers))

        price_map: Dict[str, Dict[str, float]] = {}
        cursor = symbols_col.find(
            {"symbol": {"$in": symbol_filter}},
            {"symbol": 1, "day_low": 1, "low": 1, "high": 1, "ltp": 1, "close": 1, "ohlc": 1}
        )

        async for doc in cursor:
            sym = doc.get("symbol")
            if not sym:
                continue

            ohlc = doc.get("ohlc") or {}
            low_val = doc.get("low") or doc.get("day_low") or ohlc.get("low")
            high_val = doc.get("high") or ohlc.get("high")
            ltp_val = doc.get("ltp") or doc.get("close") or ohlc.get("close")

            # Fallbacks
            if low_val is None:
                low_val = ltp_val
            if high_val is None:
                high_val = ltp_val
            if ltp_val is None:
                ltp_val = low_val or high_val

            if low_val is not None and high_val is not None:
                item = {
                    "low": float(low_val),
                    "high": float(high_val),
                    "ltp": float(ltp_val) if ltp_val is not None else float(low_val)
                }
                price_map[sym] = item
                price_map[patch_symbol(sym)] = item

        return price_map

    @staticmethod
    def _download_chunk(chunk: List[str]) -> Dict[str, Dict[str, float]]:
        """Worker function to download a single chunk of tickers via yfinance."""
        results: Dict[str, Dict[str, float]] = {}
        try:
            data = yf.download(chunk, period="1d", group_by="ticker", threads=True, progress=False)
            for symbol in chunk:
                try:
                    ticker_df = data if len(chunk) == 1 else (data[symbol] if symbol in data else None)
                    if ticker_df is not None and not ticker_df.empty:
                        low_series = ticker_df["Low"].dropna()
                        high_series = ticker_df["High"].dropna()
                        close_series = ticker_df["Close"].dropna()

                        if not low_series.empty and not high_series.empty:
                            low_val = float(low_series.iloc[-1])
                            high_val = float(high_series.iloc[-1])
                            ltp_val = float(close_series.iloc[-1]) if not close_series.empty else low_val

                            item = {"low": low_val, "high": high_val, "ltp": ltp_val}
                            results[symbol] = item
                            results[symbol.replace(".NS", "")] = item
                except Exception:
                    pass
        except Exception as e:
            logging.error("Error downloading yfinance chunk: %s", e)
        return results

    @classmethod
    def fetch_prices_from_yfinance(cls, tickers: List[str], chunk_size: int = 100, max_workers: int = 8) -> Dict[str, Dict[str, float]]:
        """Batch-fetches intraday prices in parallel using ThreadPoolExecutor."""
        price_map: Dict[str, Dict[str, float]] = {}
        patched_tickers = list(set(patch_symbol(t) for t in tickers if t))
        chunks = [patched_tickers[i:i + chunk_size] for i in range(0, len(patched_tickers), chunk_size)]

        logging.info("Fetching yfinance data for %d tickers in %d parallel batches...", len(patched_tickers), len(chunks))

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [executor.submit(cls._download_chunk, chunk) for chunk in chunks]
            for future in as_completed(futures):
                chunk_res = future.result()
                price_map.update(chunk_res)

        return price_map

    @classmethod
    async def get_prices(cls, symbols_col, stats_col, config_col, tickers: List[str]) -> Tuple[Dict[str, Dict[str, float]], str, Optional[datetime], Optional[float]]:
        """
        Orchestrates price fetching: uses symbols cache if price_last_update <= 10 mins, else yfinance fallback.
        Returns (price_data, data_source_used, price_last_update_dt, age_minutes).
        """
        price_dt, age_minutes = await cls.get_price_last_update(stats_col, symbols_col, config_col)
        is_fresh = (age_minutes is not None and age_minutes <= 10.0)

        if is_fresh:
            data_source = "symbols_collection"
            logging.info("✅ Price cache is FRESH (%.1f mins old <= 10m). Using symbols collection for prices.", age_minutes)
            price_map = await cls.fetch_prices_from_symbols(symbols_col, tickers)
            logging.info("Retrieved prices for %d symbols from DB symbols collection.", len(price_map) // 2)
            return price_map, data_source, price_dt, age_minutes

        data_source = "yfinance_batch"
        age_str = f"{age_minutes:.1f} mins old" if age_minutes is not None else "missing"
        logging.info("⚠️ Price cache is STALE (%s > 10m). Falling back to yfinance batch download.", age_str)
        loop = asyncio.get_event_loop()
        price_map = await loop.run_in_executor(None, cls.fetch_prices_from_yfinance, tickers)
        logging.info("Retrieved prices for %d symbols from yfinance batch.", len(price_map) // 2)
        return price_map, data_source, price_dt, age_minutes
