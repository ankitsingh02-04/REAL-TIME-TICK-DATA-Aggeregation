import redis
import json
import logging
import os
from datetime import datetime
from config import REDIS_HOST, REDIS_PORT, SYMBOL

# -----------------------
# Logging Configuration
# -----------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# -----------------------
# Helper Functions
# -----------------------

def get_minute_key(timestamp):
    dt = datetime.fromisoformat(timestamp)
    return dt.strftime("%Y%m%d_%H%M")


def calculate_ohlcv(ticks):
    prices = [t["price"] for t in ticks]
    volumes = [t["volume"] for t in ticks]

    return {
        "open": prices[0],
        "high": max(prices),
        "low": min(prices),
        "close": prices[-1],
        "volume": sum(volumes)
    }


# -----------------------
# Main Aggregator
# -----------------------

def main():

    # Ensure output folder exists
    os.makedirs("output", exist_ok=True)

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pubsub = r.pubsub()
    pubsub.subscribe(SYMBOL)

    logging.info(f"Subscribed to {SYMBOL}")

    minute_buffer = {}
    current_minute = None

    for message in pubsub.listen():

        if message["type"] != "message":
            continue

        try:
            tick = json.loads(message["data"])
            minute_key = get_minute_key(tick["timestamp"])

            if current_minute is None:
                current_minute = minute_key

            # If minute changes → aggregate previous
            if minute_key != current_minute:

                if current_minute in minute_buffer:

                    summary = calculate_ohlcv(minute_buffer[current_minute])
                    redis_key = f"{SYMBOL}:{current_minute}"

                    # Store in Redis
                    r.set(redis_key, json.dumps(summary))
                    logging.info(f"Published {redis_key} → {summary}")
                    print(f"Published {redis_key} → {summary}")

                    # Save to file
                    with open("output/minute_data.json", "a") as f:
                        json.dump({
                            "key": redis_key,
                            "data": summary
                        }, f, indent=4)
                        f.write("\n")

                # Reset buffer
                minute_buffer = {}
                current_minute = minute_key

            minute_buffer.setdefault(minute_key, []).append(tick)

        except Exception as e:
            logging.error(f"Error: {e}")


if __name__ == "__main__":
    main()