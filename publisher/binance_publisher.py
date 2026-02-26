import websocket
import json
import redis
import time
from datetime import datetime
from config import REDIS_HOST, REDIS_PORT, SYMBOL

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

socket = f"wss://stream.binance.com:9443/ws/{SYMBOL.lower()}@trade"

def on_message(ws, message):
    try:
        data = json.loads(message)

        tick = {
            "symbol": SYMBOL,
            "price": float(data["p"]),
            "volume": float(data["q"]),
            "timestamp": datetime.fromtimestamp(data["T"] / 1000).isoformat()
        }

        r.publish(SYMBOL, json.dumps(tick))
        print("Published Tick:", tick)

    except Exception as e:
        print("Error processing message:", e)


def on_error(ws, error):
    print("WebSocket Error:", error)


def on_close(ws, close_status_code, close_msg):
    print("WebSocket Closed. Reconnecting in 5 seconds...")
    time.sleep(5)
    start_ws()


def on_open(ws):
    print("Connected to Binance WebSocket")


def start_ws():
    ws = websocket.WebSocketApp(socket,
                                on_message=on_message,
                                on_error=on_error,
                                on_close=on_close)
    ws.on_open = on_open
    ws.run_forever()


if __name__ == "__main__":
    start_ws()