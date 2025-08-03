import asyncio
import json
import logging
import time
import zmq
import zmq.asyncio
import websockets
import msgpack
from typing import Dict, Any
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class BinanceMarketStreamer:
    def __init__(self, zmq_port: int = 5555):
        self.zmq_port = zmq_port
        self.symbols = ["btcusdt", "ethusdt"]
        self.websocket_url = "wss://stream.binance.com:9443/ws/"
        self.stream_names = [f"{symbol}@ticker" for symbol in self.symbols]
        self.stream_url = f"{self.websocket_url}{'/'.join(self.stream_names)}"
        self.zmq_context = zmq.asyncio.Context()
        self.publisher = None
        self.websocket = None
        self.is_running = False
        self.reconnect_delay = 5  
        
    async def setup_zmq(self):
        """Initialize ZMQ publisher socket"""
        try:
            self.publisher = self.zmq_context.socket(zmq.PUB)
            self.publisher.bind(f"tcp://*:{self.zmq_port}")
            logger.info(f"ZMQ Publisher bound to port {self.zmq_port}")
        except Exception as e:
            logger.error(f"Failed to setup ZMQ: {e}")
            raise

    async def connect_websocket(self):
        """Connect to Binance WebSocket with retry logic"""
        max_retries = 5
        retry_count = 0
        
        while retry_count < max_retries and self.is_running:
            try:
                logger.info(f"Connecting to Binance WebSocket: {self.stream_url}")
                self.websocket = await websockets.connect(
                    self.stream_url,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=10
                )
                logger.info("Successfully connected to Binance WebSocket")
                return True
                
            except Exception as e:
                retry_count += 1
                logger.error(f"WebSocket connection failed (attempt {retry_count}/{max_retries}): {e}")
                if retry_count < max_retries:
                    await asyncio.sleep(self.reconnect_delay)
                else:
                    logger.error("Max retries exceeded. Unable to connect to WebSocket")
                    return False
        
        return False

    def process_ticker_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Process and structure ticker data"""
        try:
            return {
                "symbol": data["s"],
                "price": float(data["c"]),
                "price_change": float(data["P"]),
                "volume": float(data["v"]),
                "high": float(data["h"]),
                "low": float(data["l"]),
                "timestamp": int(data["E"]),
                "event_time": int(time.time() * 1000)
            }
        except (KeyError, ValueError) as e:
            logger.error(f"Error processing ticker data: {e}")
            return None

    async def publish_data(self, processed_data: Dict[str, Any]):
        """Publish data via ZMQ"""
        try:
            if self.publisher and processed_data:
                # Create message with topic (symbol) and data
                topic = processed_data["symbol"].encode()
                message = msgpack.packb(processed_data)
                
                await self.publisher.send_multipart([topic, message])
                logger.debug(f"Published data for {processed_data['symbol']}: {processed_data['price']}")
                
        except Exception as e:
            logger.error(f"Error publishing data: {e}")

    async def handle_websocket_messages(self):
        """Handle incoming WebSocket messages"""
        try:
            async for message in self.websocket:
                try:
                    data = json.loads(message)
                    processed_data = self.process_ticker_data(data)
                    
                    if processed_data:
                        await self.publish_data(processed_data)
                        
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to decode JSON message: {e}")
                except Exception as e:
                    logger.error(f"Error handling message: {e}")
                    
        except websockets.exceptions.ConnectionClosed:
            logger.warning("WebSocket connection closed")
        except Exception as e:
            logger.error(f"WebSocket error: {e}")

    async def reconnect_loop(self):
        """Main reconnection loop"""
        while self.is_running:
            try:
                if await self.connect_websocket():
                    await self.handle_websocket_messages()
                
                if self.is_running:
                    logger.info(f"Reconnecting in {self.reconnect_delay} seconds...")
                    await asyncio.sleep(self.reconnect_delay)
                    
            except Exception as e:
                logger.error(f"Unexpected error in reconnect loop: {e}")
                await asyncio.sleep(self.reconnect_delay)

    async def start(self):
        """Start the market streamer"""
        self.is_running = True
        logger.info("Starting Binance Market Streamer...")
        
        try:
            await self.setup_zmq()
            await self.reconnect_loop()
            
        except KeyboardInterrupt:
            logger.info("Received interrupt signal")
        finally:
            await self.stop()

    async def stop(self):
        """Stop the market streamer and cleanup"""
        logger.info("Stopping Binance Market Streamer...")
        self.is_running = False
        
        if self.websocket:
            await self.websocket.close()
            
        if self.publisher:
            self.publisher.close()
            
        if self.zmq_context:
            self.zmq_context.term()
            
        logger.info("Market Streamer stopped")

async def main():
    """Main entry point"""
    streamer = BinanceMarketStreamer()
    
    try:
        await streamer.start()
    except KeyboardInterrupt:
        logger.info("Shutting down gracefully...")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
    finally:
        await streamer.stop()

if __name__ == "__main__":
    asyncio.run(main())