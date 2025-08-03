"use client";

import { useEffect, useState } from "react";
import {
  TrendingUp,
  TrendingDown,
  Activity,
  DollarSign,
  Clock,
  ArrowUpRight,
  ArrowDownRight,
} from "lucide-react";

interface PriceData {
  price: number;
  timestamp: number;
  volume: number;
  high: number;
  low: number;
  price_change: number;
}

interface Order {
  id: number;
  symbol: string;
  side: string;
  quantity: number;
  price: number;
  status: string;
  created_at: string;
  executed_at: string | null;
}

interface WebSocketMessage {
  type: string;
  symbol?: string;
  price?: number;
  timestamp?: number;
  prices?: Record<string, PriceData>;
  [key: string]: any;
}

type SizeMode = "QUANTITY" | "USD";

interface SizeConfig {
  mode: SizeMode;
  value: number;
}

const DEFAULT_SIZE_CONFIG: Record<string, SizeConfig> = {
  BTCUSDT: { mode: "QUANTITY", value: 0.001 },
  ETHUSDT: { mode: "QUANTITY", value: 0.01 },
};

export default function TradingDashboard() {
  const [prices, setPrices] = useState<Record<string, PriceData>>({});
  const [orders, setOrders] = useState<Order[]>([]);
  const [connectionStatus, setConnectionStatus] = useState<
    "connecting" | "connected" | "disconnected"
  >("connecting");
  const [ws, setWs] = useState<WebSocket | null>(null);
  const [pending, setPending] = useState<Record<string, boolean>>({});
  const [sizeConfig, setSizeConfig] =
    useState<Record<string, SizeConfig>>(DEFAULT_SIZE_CONFIG);

  // Load persisted sizeConfig
  useEffect(() => {
    const stored = localStorage.getItem("sizeConfig");
    if (stored) {
      try {
        setSizeConfig(JSON.parse(stored));
      } catch {}
    }
  }, []);

  useEffect(() => {
    localStorage.setItem("sizeConfig", JSON.stringify(sizeConfig));
  }, [sizeConfig]);

  const isOrder = (obj: any): obj is Order => {
    return (
      obj &&
      typeof obj.id === "number" &&
      typeof obj.symbol === "string" &&
      typeof obj.side === "string" &&
      typeof obj.quantity === "number" &&
      typeof obj.price === "number" &&
      typeof obj.status === "string" &&
      typeof obj.created_at === "string"
    );
  };

  const upsertOrder = (prev: Order[], order: Order): Order[] => {
    const existingIndex = prev.findIndex((o) => o.id === order.id);
    if (existingIndex >= 0) {
      const updated = [...prev];
      updated[existingIndex] = order;
      return updated;
    } else {
      return [order, ...prev.slice(0, 49)];
    }
  };

  useEffect(() => {
    let websocket: WebSocket | null = null;

    const connect = () => {
      try {
        const rawWsUrl =
          process.env.NEXT_PUBLIC_WS_URL || "ws://localhost:8000/ws";
        const wsUrl = rawWsUrl.endsWith("/ws") ? rawWsUrl : `${rawWsUrl}/ws`;
        websocket = new WebSocket(wsUrl);

        websocket.onopen = () => {
          console.log("WebSocket connected");
          setConnectionStatus("connected");
          setWs(websocket);
        };

        websocket.onmessage = (event) => {
          try {
            const data: WebSocketMessage = JSON.parse(event.data);
            switch (data.type) {
              case "initial_prices":
                if (data.prices) {
                  setPrices(data.prices);
                }
                break;
              case "price_update":
                if (data.symbol && data.price !== undefined) {
                  setPrices((prev) => ({
                    ...prev,
                    [data.symbol!]: {
                      ...prev[data.symbol!],
                      price: data.price!,
                      timestamp: data.timestamp || Date.now(),
                    },
                  }));
                }
                break;
              case "order_update":
                if (isOrder(data)) {
                  setOrders((prev) => upsertOrder(prev, data));
                } else {
                  console.warn("Malformed order_update:", data);
                }
                break;
              default:
                break;
            }
          } catch (error) {
            console.error("Error parsing WebSocket message:", error);
          }
        };

        websocket.onerror = (error) => {
          console.error("WebSocket error:", error);
          setConnectionStatus("disconnected");
        };

        websocket.onclose = () => {
          console.log("WebSocket disconnected");
          setConnectionStatus("disconnected");
          setWs(null);
          setTimeout(connect, 3000);
        };
      } catch (error) {
        console.error("Failed to connect WebSocket:", error);
        setConnectionStatus("disconnected");
        setTimeout(connect, 3000);
      }
    };

    connect();
    return () => {
      if (websocket) websocket.close();
    };
  }, []);

  useEffect(() => {
    const fetchOrders = async () => {
      try {
        const apiUrl =
          process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000";
        const response = await fetch(`${apiUrl}/orders?limit=50`);
        if (response.ok) {
          const ordersData = await response.json();
          setOrders(ordersData);
        } else {
          console.error("Failed to fetch orders:", await response.text());
        }
      } catch (error) {
        console.error("Error fetching orders:", error);
      }
    };

    fetchOrders();
  }, []);

  const formatPrice = (price: number) => {
    return new Intl.NumberFormat("en-US", {
      style: "currency",
      currency: "USD",
      minimumFractionDigits: 2,
      maximumFractionDigits: 8,
    }).format(price);
  };

  const formatTime = (timestamp: string | number) => {
    let s = typeof timestamp === "string" ? timestamp : String(timestamp);
    if (typeof timestamp === "string" && !timestamp.endsWith("Z")) {
      s = `${timestamp}Z`;
    }
    const date = new Date(
      typeof timestamp === "string" ? s : (timestamp as number)
    );
    return date.toLocaleTimeString();
  };

  const getPriceChangeIcon = (change: number) => {
    if (change > 0) return <ArrowUpRight className="h-4 w-4" />;
    if (change < 0) return <ArrowDownRight className="h-4 w-4" />;
    return <Activity className="h-4 w-4" />;
  };

  const computeQuantity = (symbol: string): number => {
    const config = sizeConfig[symbol];
    const price = prices[symbol]?.price || 1;
    if (!config) return 0;
    if (config.mode === "QUANTITY") {
      return config.value;
    } else {
      if (price === 0) return 0;
      return parseFloat((config.value / price).toFixed(8));
    }
  };

  const placeOrder = async (
    symbol: string,
    side: "BUY" | "SELL",
    quantity: number
  ) => {
    const key = `${symbol}_${side}`;
    if (pending[key]) return;
    setPending((p) => ({ ...p, [key]: true }));

    try {
      const apiUrl = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000";
      const payload = {
        symbol: symbol.toUpperCase(),
        side,
        quantity,
        order_type: "MARKET",
      };

      const res = await fetch(`${apiUrl}/orders`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
        },
        body: JSON.stringify(payload),
      });

      if (!res.ok) {
        const err = await res.json();
        console.error("Order failed:", err);
        alert(`Order failed: ${err.detail || JSON.stringify(err)}`);
        return;
      }

      const order: Order = await res.json();
      setOrders((prev) => upsertOrder(prev, order));
      console.log("Order placed:", order);
    } catch (e) {
      console.error("Order placement error:", e);
      alert("Order placement error, see console.");
    } finally {
      setPending((p) => ({ ...p, [key]: false }));
    }
  };

  return (
    <div className="min-h-screen bg-black text-white p-6">
      <div className="max-w-7xl mx-auto">
        {/* Header */}
        <div className="mb-8 relative">
          <div className="absolute inset-0 bg-gradient-to-r from-white/5 to-transparent rounded-2xl blur-xl" />
          <div className="relative bg-gray-900/50 backdrop-blur-sm border border-gray-800 rounded-2xl p-8 transition-all duration-500 hover:border-gray-700">
            <div className="flex items-center justify-between">
              <div>
                <h1 className="text-4xl font-bold bg-gradient-to-r from-white to-gray-300 bg-clip-text text-transparent">
                  Trading Dashboard
                </h1>
                <p className="text-gray-400 mt-2 text-lg">
                  Real-time cryptocurrency market data and order management
                </p>
              </div>
              <div className="flex items-center space-x-2">
                <div
                  className={`flex items-center space-x-3 px-4 py-2 rounded-full text-sm font-medium transition-all duration-300 ${
                    connectionStatus === "connected"
                      ? "bg-emerald-500/20 text-emerald-400 border border-emerald-500/30"
                      : connectionStatus === "connecting"
                      ? "bg-yellow-500/20 text-yellow-400 border border-yellow-500/30"
                      : "bg-red-500/20 text-red-400 border border-red-500/30"
                  }`}
                >
                  <div
                    className={`w-2 h-2 rounded-full transition-all duration-300 ${
                      connectionStatus === "connected"
                        ? "bg-emerald-400 animate-pulse"
                        : connectionStatus === "connecting"
                        ? "bg-yellow-400 animate-pulse"
                        : "bg-red-400"
                    }`}
                  />
                  {connectionStatus === "connected"
                    ? "Live"
                    : connectionStatus === "connecting"
                    ? "Connecting"
                    : "Disconnected"}
                </div>
              </div>
            </div>
          </div>
        </div>

        {/* Market Data Cards */}
        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-2 gap-6 mb-8">
          {Object.entries(prices).map(([symbol, data]) => (
            <div
              key={symbol}
              className="group relative bg-gray-900/50 backdrop-blur-sm border border-gray-800 rounded-2xl p-6 transition-all duration-500 hover:border-gray-700 hover:bg-gray-900/70 hover:scale-[1.02] hover:shadow-2xl hover:shadow-white/5"
            >
              <div className="absolute inset-0 bg-gradient-to-br from-white/5 to-transparent rounded-2xl opacity-0 group-hover:opacity-100 transition-opacity duration-500" />

              <div className="relative">
                <div className="flex items-center justify-between mb-6">
                  <div className="flex items-center space-x-4">
                    <div className="p-3 bg-gradient-to-br from-white/10 to-white/5 rounded-xl border border-white/10 transition-all duration-300 group-hover:from-white/20 group-hover:to-white/10">
                      <DollarSign className="h-6 w-6 text-white" />
                    </div>
                    <div>
                      <h3 className="text-xl font-bold text-white">{symbol}</h3>
                      <p className="text-gray-400">Live Price</p>
                    </div>
                  </div>
                  <div
                    className={`flex items-center space-x-2 px-3 py-1 rounded-full bg-gray-800/50 border transition-all duration-300 ${
                      data.price_change > 0
                        ? "border-emerald-500/30 text-emerald-400"
                        : data.price_change < 0
                        ? "border-red-500/30 text-red-400"
                        : "border-gray-600 text-gray-400"
                    }`}
                  >
                    {getPriceChangeIcon(data.price_change)}
                    <span className="text-sm font-medium">
                      {data.price_change > 0 ? "+" : ""}
                      {data.price_change?.toFixed(2)}%
                    </span>
                  </div>
                </div>

                <div className="space-y-4">
                  <div>
                    <div className="text-3xl font-bold text-white mb-1 transition-all duration-300 group-hover:text-4xl">
                      {formatPrice(data.price)}
                    </div>
                    <div className="text-gray-400">
                      Updated {formatTime(data.timestamp)}
                    </div>
                  </div>

                  <div className="grid grid-cols-3 gap-4 pt-4 border-t border-gray-800">
                    <div className="text-center">
                      <div className="text-xs text-gray-500 uppercase tracking-wider mb-1">
                        24h High
                      </div>
                      <div className="text-sm font-semibold text-emerald-400">
                        {data.high ? formatPrice(data.high) : "-"}
                      </div>
                    </div>
                    <div className="text-center">
                      <div className="text-xs text-gray-500 uppercase tracking-wider mb-1">
                        24h Low
                      </div>
                      <div className="text-sm font-semibold text-red-400">
                        {data.low ? formatPrice(data.low) : "-"}
                      </div>
                    </div>
                    <div className="text-center">
                      <div className="text-xs text-gray-500 uppercase tracking-wider mb-1">
                        Volume
                      </div>
                      <div className="text-sm font-semibold text-white">
                        {data.volume ? data.volume.toLocaleString() : "-"}
                      </div>
                    </div>
                  </div>
                </div>
              </div>
            </div>
          ))}
        </div>

        {/* Orders Section */}
        <div className="relative bg-gray-900/50 backdrop-blur-sm border border-gray-800 rounded-2xl p-8 transition-all duration-500 hover:border-gray-700">
          <div className="absolute inset-0 bg-gradient-to-br from-white/5 to-transparent rounded-2xl opacity-0 hover:opacity-100 transition-opacity duration-500" />

          <div className="relative">
            <div className="flex items-center justify-between mb-6">
              <div className="flex items-center space-x-4">
                <div className="p-3 bg-gradient-to-br from-white/10 to-white/5 rounded-xl border border-white/10">
                  <Activity className="h-6 w-6 text-white" />
                </div>
                <div>
                  <h2 className="text-2xl font-bold text-white">
                    Recent Orders
                  </h2>
                  <p className="text-gray-400">
                    Live order updates and execution history
                  </p>
                </div>
              </div>
              <div className="flex items-center gap-4">
                {/* Dynamic size controls + Quick trade */}
                <div className="flex flex-col gap-4">
                  {["BTCUSDT", "ETHUSDT"].map((symbol) => (
                    <div
                      key={symbol}
                      className="flex flex-col md:flex-row items-start md:items-center gap-3"
                    >
                      <div className="flex items-center gap-2">
                        <div className="font-semibold">{symbol} size:</div>
                        <select
                          value={sizeConfig[symbol]?.mode || "QUANTITY"}
                          onChange={(e) =>
                            setSizeConfig((sc) => ({
                              ...sc,
                              [symbol]: {
                                ...(sc[symbol] || {
                                  mode: "QUANTITY",
                                  value: 0,
                                }),
                                mode: e.target.value as SizeMode,
                              },
                            }))
                          }
                          className="px-2 py-1 bg-gray-800 rounded text-sm"
                        >
                          <option value="QUANTITY">Quantity</option>
                          <option value="USD">USD</option>
                        </select>
                        <input
                          type="number"
                          step="any"
                          value={sizeConfig[symbol]?.value || 0}
                          onChange={(e) =>
                            setSizeConfig((sc) => ({
                              ...sc,
                              [symbol]: {
                                ...(sc[symbol] || {
                                  mode: "QUANTITY",
                                  value: 0,
                                }),
                                value: parseFloat(e.target.value) || 0,
                              },
                            }))
                          }
                          className="w-24 px-2 py-1 bg-gray-800 rounded text-sm"
                        />
                        <div className="text-xs text-gray-400">
                          ≈ {computeQuantity(symbol)}{" "}
                          {symbol.replace("USDT", "")}
                        </div>
                      </div>
                      <div className="flex gap-2">
                        <button
                          disabled={!!pending[`${symbol}_BUY`]}
                          className="px-3 py-2 bg-emerald-500 rounded text-xs font-medium disabled:opacity-50"
                          onClick={() =>
                            placeOrder(symbol, "BUY", computeQuantity(symbol))
                          }
                        >
                          {pending[`${symbol}_BUY`]
                            ? "Buying..."
                            : `Buy ${symbol.replace("USDT", "")}`}
                        </button>
                        <button
                          disabled={!!pending[`${symbol}_SELL`]}
                          className="px-3 py-2 bg-red-500 rounded text-xs font-medium disabled:opacity-50"
                          onClick={() =>
                            placeOrder(symbol, "SELL", computeQuantity(symbol))
                          }
                        >
                          {pending[`${symbol}_SELL`]
                            ? "Selling..."
                            : `Sell ${symbol.replace("USDT", "")}`}
                        </button>
                      </div>
                    </div>
                  ))}
                </div>

                <div className="px-4 py-2 bg-gray-800/50 rounded-full border border-gray-700">
                  <span className="text-gray-300 font-medium">
                    {orders.length} orders
                  </span>
                </div>
              </div>
            </div>

            <div className="overflow-x-auto">
              <table className="w-full">
                <thead>
                  <tr className="border-b border-gray-800">
                    <th className="text-left py-4 px-4 font-semibold text-gray-300 uppercase tracking-wider text-sm">
                      Order ID
                    </th>
                    <th className="text-left py-4 px-4 font-semibold text-gray-300 uppercase tracking-wider text-sm">
                      Symbol
                    </th>
                    <th className="text-left py-4 px-4 font-semibold text-gray-300 uppercase tracking-wider text-sm">
                      Side
                    </th>
                    <th className="text-left py-4 px-4 font-semibold text-gray-300 uppercase tracking-wider text-sm">
                      Quantity
                    </th>
                    <th className="text-left py-4 px-4 font-semibold text-gray-300 uppercase tracking-wider text-sm">
                      Price
                    </th>
                    <th className="text-left py-4 px-4 font-semibold text-gray-300 uppercase tracking-wider text-sm">
                      Status
                    </th>
                    <th className="text-left py-4 px-4 font-semibold text-gray-300 uppercase tracking-wider text-sm">
                      Time
                    </th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-gray-800">
                  {orders.length === 0 ? (
                    <tr>
                      <td colSpan={7} className="text-center py-12">
                        <div className="flex flex-col items-center space-y-3">
                          <Activity className="h-12 w-12 text-gray-600" />
                          <p className="text-gray-400 text-lg">
                            No orders yet. Orders will appear here as they are
                            placed.
                          </p>
                        </div>
                      </td>
                    </tr>
                  ) : (
                    orders.map((order) => (
                      <tr
                        key={order.id}
                        className="hover:bg-gray-800/30 transition-all duration-300 group"
                      >
                        <td className="py-4 px-4 text-sm font-mono text-white group-hover:text-gray-200">
                          #{order.id}
                        </td>
                        <td className="py-4 px-4 text-sm font-semibold text-white group-hover:text-gray-200">
                          {order.symbol}
                        </td>
                        <td className="py-4 px-4">
                          <span
                            className={`inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold border transition-all duration-300 ${
                              order.side === "BUY"
                                ? "bg-emerald-500/20 text-emerald-400 border-emerald-500/30"
                                : "bg-red-500/20 text-red-400 border-red-500/30"
                            }`}
                          >
                            {order.side === "BUY" ? (
                              <TrendingUp className="h-3 w-3 mr-1" />
                            ) : (
                              <TrendingDown className="h-3 w-3 mr-1" />
                            )}
                            {order.side}
                          </span>
                        </td>
                        <td className="py-4 px-4 text-sm text-white group-hover:text-gray-200">
                          {order.quantity}
                        </td>
                        <td className="py-4 px-4 text-sm font-mono text-white group-hover:text-gray-200">
                          {formatPrice(order.price)}
                        </td>
                        <td className="py-4 px-4">
                          <span
                            className={`inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold border transition-all duration-300 ${
                              order.status === "FILLED"
                                ? "bg-emerald-500/20 text-emerald-400 border-emerald-500/30"
                                : order.status === "PENDING"
                                ? "bg-yellow-500/20 text-yellow-400 border-yellow-500/30"
                                : "bg-red-500/20 text-red-400 border-red-500/30"
                            }`}
                          >
                            {order.status}
                          </span>
                        </td>
                        <td className="py-4 px-4 text-sm text-gray-400 group-hover:text-gray-300">
                          <div className="flex items-center space-x-2">
                            <Clock className="h-3 w-3" />
                            <span className="font-mono">
                              {formatTime(
                                order.executed_at || order.created_at
                              )}
                            </span>
                          </div>
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
