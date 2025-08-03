import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import List, Optional

import msgpack
import uvicorn
import zmq
import zmq.asyncio
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, Enum as SqlEnum
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session

from database import get_db, init_db
from models import Order, OrderStatus, OrderSide
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

current_prices = {}
websocket_connections = []
class OrderCreate(BaseModel):
    symbol: str
    side: str  # BUY or SELL
    quantity: float
    order_type: str = "MARKET"

class OrderResponse(BaseModel):
    id: int
    symbol: str
    side: str
    quantity: float
    price: Optional[float]
    status: str
    created_at: datetime
    executed_at: Optional[datetime]

class PriceUpdate(BaseModel):
    symbol: str
    price: float
    timestamp: int

# ZMQ Market Data Subscriber
class MarketDataSubscriber:
    def __init__(self, zmq_url: str = "tcp://market-streamer:5555"):
        self.zmq_url = zmq_url
        self.context = zmq.asyncio.Context()
        self.subscriber = None
        self.is_running = False

    async def start(self):
        """Start the ZMQ subscriber"""
        try:
            self.subscriber = self.context.socket(zmq.SUB)
            self.subscriber.connect(self.zmq_url)
            
            # Subscribe to all symbols
            self.subscriber.setsockopt(zmq.SUBSCRIBE, b"BTCUSDT")
            self.subscriber.setsockopt(zmq.SUBSCRIBE, b"ETHUSDT")
            
            self.is_running = True
            logger.info(f"Market data subscriber connected to {self.zmq_url}")
            
            # Start listening for messages
            asyncio.create_task(self.listen_for_prices())
            
        except Exception as e:
            logger.error(f"Failed to start market data subscriber: {e}")

    async def listen_for_prices(self):
        """Listen for price updates from ZMQ"""
        while self.is_running:
            try:
                topic, message = await self.subscriber.recv_multipart()
                data = msgpack.unpackb(message, raw=False)
                
                symbol = data["symbol"]
                price = data["price"]
                
                # Update global price cache
                current_prices[symbol] = {
                    "price": price,
                    "timestamp": data["timestamp"],
                    "volume": data["volume"],
                    "high": data["high"],
                    "low": data["low"],
                    "price_change": data["price_change"]
                }
                
                # Broadcast to WebSocket clients
                await broadcast_price_update({
                    "type": "price_update",
                    "symbol": symbol,
                    "price": price,
                    "timestamp": data["timestamp"]
                })
                
                logger.debug(f"Updated price for {symbol}: {price}")
                
            except Exception as e:
                logger.error(f"Error receiving market data: {e}")
                await asyncio.sleep(1)

    async def stop(self):
        """Stop the subscriber"""
        self.is_running = False
        if self.subscriber:
            self.subscriber.close()
        self.context.term()

# WebSocket connection manager
async def broadcast_price_update(data: dict):
    """Broadcast price updates to all connected WebSocket clients"""
    if websocket_connections:
        disconnected = []
        for websocket in websocket_connections:
            try:
                await websocket.send_text(json.dumps(data))
            except:
                disconnected.append(websocket)
        
        # Remove disconnected clients
        for ws in disconnected:
            websocket_connections.remove(ws)

async def broadcast_order_update(order_data: dict):
    """Broadcast order updates to all connected WebSocket clients"""
    data = {
        "type": "order_update",
        **order_data
    }
    await broadcast_price_update(data)

# Global market data subscriber instance
market_subscriber = MarketDataSubscriber()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    logger.info("Starting Order Manager service...")
    init_db()
    await market_subscriber.start()
    yield
    # Shutdown
    logger.info("Shutting down Order Manager service...")
    await market_subscriber.stop()

# FastAPI app
app = FastAPI(title="Trading Order Manager", version="1.0.0", lifespan=lifespan)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "timestamp": datetime.utcnow()}

@app.get("/prices")
async def get_current_prices():
    """Get current market prices"""
    return {"prices": current_prices}

@app.post("/orders", response_model=OrderResponse)
async def place_order(order_data: OrderCreate, db: Session = Depends(get_db)):
    """Place a new order"""
    try:
        # Get current price for the symbol
        if order_data.symbol not in current_prices:
            raise HTTPException(status_code=400, detail=f"Price not available for {order_data.symbol}")
        
        current_price = current_prices[order_data.symbol]["price"]
        
        # Create new order
        order = Order(
            symbol=order_data.symbol,
            side=OrderSide.BUY if order_data.side.upper() == "BUY" else OrderSide.SELL,
            quantity=order_data.quantity,
            price=current_price,
            status=OrderStatus.FILLED,  # Market orders are immediately filled
            executed_at=datetime.utcnow()
        )
        
        db.add(order)
        db.commit()
        db.refresh(order)
        
        logger.info(f"Order placed: {order.id} - {order.symbol} {order.side.value} {order.quantity} @ {order.price}")
        
        # Broadcast order update
        await broadcast_order_update({
            "id": order.id,
            "symbol": order.symbol,
            "side": order.side.value,
            "quantity": float(order.quantity),
            "price": float(order.price),
            "status": order.status.value,
            "created_at": order.created_at.isoformat(),
            "executed_at": order.executed_at.isoformat() if order.executed_at else None
        })
        
        return OrderResponse(
            id=order.id,
            symbol=order.symbol,
            side=order.side.value,
            quantity=float(order.quantity),
            price=float(order.price),
            status=order.status.value,
            created_at=order.created_at,
            executed_at=order.executed_at
        )
        
    except Exception as e:
        logger.error(f"Error placing order: {e}")
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/orders", response_model=List[OrderResponse])
async def get_orders(
    symbol: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = 100,
    db: Session = Depends(get_db)
):
    """Get orders with optional filtering"""
    try:
        query = db.query(Order)
        
        if symbol:
            query = query.filter(Order.symbol == symbol.upper())
        
        if status:
            query = query.filter(Order.status == OrderStatus(status.upper()))
        
        orders = query.order_by(Order.created_at.desc()).limit(limit).all()
        
        return [
            OrderResponse(
                id=order.id,
                symbol=order.symbol,
                side=order.side.value,
                quantity=float(order.quantity),
                price=float(order.price) if order.price else None,
                status=order.status.value,
                created_at=order.created_at,
                executed_at=order.executed_at
            )
            for order in orders
        ]
        
    except Exception as e:
        logger.error(f"Error fetching orders: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time updates"""
    await websocket.accept()
    websocket_connections.append(websocket)
    
    try:
        # Send current prices on connection
        if current_prices:
            await websocket.send_text(json.dumps({
                "type": "initial_prices",
                "prices": current_prices
            }))
        
        # Keep connection alive
        while True:
            await websocket.receive_text()
            
    except WebSocketDisconnect:
        websocket_connections.remove(websocket)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        if websocket in websocket_connections:
            websocket_connections.remove(websocket)

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="info"
    )