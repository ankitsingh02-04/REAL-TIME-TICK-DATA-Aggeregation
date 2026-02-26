import websocket
import json

def on_message(ws, message):
    data = json.loads(message)
    print("Received:", data["p"], data["q"])

def on_open(ws):
    print("Connected to Binance")

socket = "wss://stream.binance.com:9443/ws/btcusdt@trade"

ws = websocket.WebSocketApp(socket,
                            on_message=on_message)

ws.on_open = on_open
ws.run_forever()