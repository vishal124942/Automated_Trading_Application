import asyncio
import logging
import os
from datetime import datetime, timedelta
from typing import Dict, Optional

import aiohttp
import msgpack
import zmq
import zmq.asyncio
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

class TradingAlgorithm:
    def __init__(
        self,
        zmq_url: Optional[str] = None,
        order_manager_url: Optional[str] = None
    ):
        self.zmq_url = zmq_url or os.environ.get("ZMQ_SUBSCRIBER_URL", "tcp://market-streamer:5555")
        self.order_manager_url = order_manager_url or os.environ.get("ORDER_MANAGER_URL", "http://order_manager:8000")
        self.context = zmq.asyncio.Context()
        self.subscriber = None
        self.current_prices: Dict[str, float] = {}
        self.last_trade_time: Dict[str, datetime] = {}
        self.cooldown_period = timedelta(seconds=1)
        self.symbols = ["BTCUSDT", "ETHUSDT"]
        self.trade_quantity = 0.001  # Small quantity for testing
        self.price_threshold = float(os.environ.get("PRICE_THRESHOLD", "0.001"))  # 0.01% default for testing
        self.previous_prices: Dict[str, float] = {}
        self.is_running = False

    async def setup_zmq(self):
        """Setup ZMQ subscriber"""
        try:
            self.subscriber = self.context.socket(zmq.SUB)
            self.subscriber.connect(self.zmq_url)
            for symbol in self.symbols:
                self.subscriber.setsockopt(zmq.SUBSCRIBE, symbol.encode())

            logger.info(f"ZMQ subscriber connected to {self.zmq_url}")

        except Exception as e:
            logger.error(f"Failed to setup ZMQ subscriber: {e}")
            raise

    async def place_order(self, symbol: str, side: str, quantity: float) -> bool:
        """Place order via FastAPI"""
        try:
            order_data = {
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "order_type": "MARKET"
            }

            async with aiohttp.ClientSession() as session:
                async with session.post(
                    f"{self.order_manager_url}/orders",
                    json=order_data,
                    timeout=aiohttp.ClientTimeout(total=10)
                ) as response:
                    if response.status == 200:
                        result = await response.json()
                        logger.info(f"Order placed successfully: {result}")
                        return True
                    else:
                        error_text = await response.text()
                        logger.error(f"Order placement failed: {response.status} - {error_text}")
                        return False

        except asyncio.TimeoutError:
            logger.error("Order placement timeout")
            return False
        except Exception as e:
            logger.error(f"Error placing order: {e}")
            return False

    def should_trade(self, symbol: str, current_price: float) -> Optional[str]:
        """Determine if we should trade based on price movement"""
        # Check cooldown
        if symbol in self.last_trade_time:
            time_since_last_trade = datetime.utcnow() - self.last_trade_time[symbol]
            if time_since_last_trade < self.cooldown_period:
                logger.debug(f"Cooldown active for {symbol}, skipping trade.")
                return None

        # Force first trade for visibility/testing
        if symbol not in self.previous_prices:
            self.previous_prices[symbol] = current_price
            logger.info(f"Initial trade seed for {symbol} at {current_price}")
            return "BUY"

        previous_price = self.previous_prices[symbol]
        price_change_percent = ((current_price - previous_price) / previous_price) * 100

        logger.debug(f"{symbol} price change: {price_change_percent:.4f}% (threshold {self.price_threshold}%)")

        # Simple momentum strategy
        if price_change_percent > self.price_threshold:
            return "BUY"
        elif price_change_percent < -self.price_threshold:
            return "SELL"

        return None

    async def process_price_update(self, symbol: str, price: float):
        """Process incoming price update and make trading decisions"""
        self.current_prices[symbol] = price

        trade_side = self.should_trade(symbol, price)

        if trade_side:
            logger.info(f"Trading signal for {symbol}: {trade_side} at price {price}")

            success = await self.place_order(symbol, trade_side, self.trade_quantity)

            if success:
                self.last_trade_time[symbol] = datetime.utcnow()
                logger.info(f"Successfully executed {trade_side} order for {symbol}")
            else:
                logger.error(f"Failed to execute {trade_side} order for {symbol}")

        # Update previous price for next comparison
        self.previous_prices[symbol] = price

        logger.debug(f"Price update: {symbol} = {price}, Last trade: {self.last_trade_time.get(symbol, 'Never')}")

    async def listen_for_prices(self):
        """Listen for price updates from ZMQ"""
        logger.info("Starting to listen for price updates...")

        while self.is_running:
            try:
                topic, message = await asyncio.wait_for(
                    self.subscriber.recv_multipart(),
                    timeout=30.0
                )

                data = msgpack.unpackb(message, raw=False)

                symbol = data.get("symbol")
                price = data.get("price")
                timestamp = data.get("timestamp")

                if not symbol or price is None:
                    logger.warning(f"Received malformed market data: {data}")
                    continue

                await self.process_price_update(symbol, price, timestamp)

            except asyncio.TimeoutError:
                logger.warning("No price updates received in 30 seconds")
                continue
            except Exception as e:
                logger.error(f"Error processing price update: {e}")
                await asyncio.sleep(1)

    async def start(self):
        """Start the trading algorithm"""
        self.is_running = True
        logger.info("Starting Trading Algorithm...")

        try:
            await self.setup_zmq()

            # Wait a bit for market data to start flowing
            logger.info("Waiting for market data to stabilize...")
            await asyncio.sleep(5)

            # Start listening for prices
            await self.listen_for_prices()

        except KeyboardInterrupt:
            logger.info("Received interrupt signal")
        except Exception as e:
            logger.error(f"Fatal error in trading algorithm: {e}")
        finally:
            await self.stop()

    async def stop(self):
        """Stop the trading algorithm"""
        logger.info("Stopping Trading Algorithm...")
        self.is_running = False

        if self.subscriber:
            self.subscriber.close()

        if self.context:
            self.context.term()

        logger.info("Trading Algorithm stopped")

    async def health_check(self):
        """Perform periodic health checks"""
        while self.is_running:
            try:
                if not self.current_prices:
                    logger.warning("No price data received yet")
                else:
                    logger.info(f"Algorithm healthy. Tracking {len(self.current_prices)} symbols")
                    for symbol, price in self.current_prices.items():
                        last_trade = self.last_trade_time.get(symbol, "Never")
                        logger.info(f"  {symbol}: ${price:.2f}, Last trade: {last_trade}")

                await asyncio.sleep(60)
            except Exception as e:
                logger.error(f"Health check error: {e}")
                await asyncio.sleep(60)

async def main():
    """Main entry point"""
    algorithm = TradingAlgorithm()

    try:
        await algorithm.setup_zmq()
        health_task = asyncio.create_task(algorithm.health_check())
        await algorithm.start()

    except KeyboardInterrupt:
        logger.info("Shutting down gracefully...")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
    finally:
        await algorithm.stop()

if __name__ == "__main__":
    asyncio.run(main())
