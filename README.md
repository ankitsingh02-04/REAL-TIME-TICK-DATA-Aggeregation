# Real-Time Tick Data Aggregation System

> A production-style, event-driven pipeline for live financial tick ingestion, OHLCV computation, and multi-target storage — powered by **Binance WebSocket**, **Redis Pub/Sub**, and **Python**.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [System Architecture](#2-system-architecture)
3. [Project Structure](#3-project-structure)
4. [Technologies Used](#4-technologies-used)
5. [Installation & Setup](#5-installation--setup)
6. [Running the System](#6-running-the-system)
7. [OHLCV Calculation Logic](#7-ohlcv-calculation-logic)
8. [Verifying Aggregated Data](#8-verifying-aggregated-data)
9. [Output Format](#9-output-format)
10. [Assignment Requirement Coverage](#10-assignment-requirement-coverage)
11. [Concepts Demonstrated](#11-concepts-demonstrated)
12. [Future Enhancements](#12-future-enhancements)
13. [Resume Description](#13-resume-description)
14. [Author](#14-author)

---

## 1. Project Overview

This project implements a **real-time streaming data pipeline** that connects to live market data, processes it in-memory, and persists aggregated results in two forms — a Redis key store and a local JSON file.

The system mirrors the **candle (candlestick) generation logic** used in production financial trading platforms. Each completed minute produces one OHLCV record — the same format used by exchanges and charting libraries like TradingView, MetaTrader, and CCXT.

### What it does

- Connects to the **Binance WebSocket API** and streams live trade ticks for `BTCUSDT`
- Publishes each tick to a **Redis Pub/Sub channel**
- Subscribes to the channel and **buffers ticks minute-by-minute** in memory
- At the end of each minute, **computes OHLCV** from the buffered ticks
- **Stores results in Redis** under a timestamped key (e.g., `BTCUSDT:20260227_0003`)
- **Saves results to a local JSON file** at `output/minute_data.json`

---

## 2. System Architecture

```
┌─────────────────────────────────────┐
│       Binance WebSocket Feed        │
│    wss://stream.binance.com/...     │
└────────────────┬────────────────────┘
                 │  Live trade ticks
                 ▼
┌─────────────────────────────────────┐
│        binance_publisher.py         │
│  Parses & publishes to Redis topic  │
└────────────────┬────────────────────┘
                 │  PUBLISH → channel: BTCUSDT
                 ▼
┌─────────────────────────────────────┐
│         Redis Pub/Sub Broker        │
│         (Docker container)          │
└────────────────┬────────────────────┘
                 │  SUBSCRIBE
                 ▼
┌─────────────────────────────────────┐
│         tick_aggregator.py          │
│  Buffers ticks; detects minute end  │
└────────────────┬────────────────────┘
                 │  Minute complete → compute OHLCV
        ┌────────┴────────┐
        ▼                 ▼
┌───────────────┐  ┌──────────────────────┐
│  Redis Key    │  │  output/minute_data  │
│  BTCUSDT:     │  │       .json          │
│  YYYYMMDD_    │  │  (append mode)       │
│  HHMM         │  └──────────────────────┘
└───────────────┘
```

### Data Flow Summary

| Stage | Component | Action |
|---|---|---|
| Ingestion | `binance_publisher.py` | Opens WebSocket, receives raw trade events |
| Transport | Redis Pub/Sub | Decouples publisher from aggregator |
| Aggregation | `tick_aggregator.py` | Buffers ticks; computes OHLCV on minute boundary |
| Storage (live) | Redis key-value | Stores latest candle per symbol per minute |
| Storage (file) | `minute_data.json` | Appends completed candles for offline analysis |

---

## 3. Project Structure

```
real-time-tick-aggregator/
│
├── publisher/
│   ├── __init__.py
│   └── binance_publisher.py      # WebSocket client + Redis publisher
│
├── aggregator/
│   ├── __init__.py
│   └── tick_aggregator.py        # Redis subscriber + OHLCV engine
│
├── output/
│   └── minute_data.json          # Persisted aggregated candle records
│
├── config.py                     # Centralized config (symbols, Redis URL, etc.)
├── requirements.txt              # Python dependencies
└── README.md                     # This file
```

### Key Files

**`config.py`** — Single source of truth for all configuration parameters such as symbol (`BTCUSDT`), Redis host/port, output paths, and WebSocket URL. Editing this file is all that's needed to change behavior.

**`binance_publisher.py`** — Connects to Binance's trade stream WebSocket, parses the incoming JSON payloads, and publishes normalized tick objects to a Redis Pub/Sub channel.

**`tick_aggregator.py`** — Subscribes to the Redis channel, maintains an in-memory buffer keyed by minute, detects minute rollovers, computes OHLCV, and writes results to Redis and the JSON file.

---

## 4. Technologies Used

| Technology | Role |
|---|---|
| Python 3.10+ | Core application logic |
| Binance WebSocket API | Real-time trade feed source |
| Redis | Message broker (Pub/Sub) + key-value result store |
| Docker | Runs the Redis container in isolation |
| JSON | Local persistence format for aggregated candles |
| Python `logging` | Structured runtime logging throughout the pipeline |

---

## 5. Installation & Setup

### Prerequisites

- Python 3.10 or higher
- Docker Desktop (or Docker Engine on Linux)
- `pip` package manager

### Step 1 — Clone the Repository

```bash
git clone <your-repo-url>
cd real-time-tick-aggregator
```

### Step 2 — Install Python Dependencies

```bash
pip install -r requirements.txt
```

### Step 3 — Start Redis via Docker

```bash
docker run -d -p 6379:6379 --name redis-tick redis
```

Expected output in Docker logs (run `docker logs redis-tick`):

```
* Ready to accept connections
```

> **Note:** The `-d` flag runs the container in the background. You can skip `-d` to watch Redis logs in the terminal.

---

## 6. Running the System

The system requires **three concurrent terminals**. Start them in the order shown below.

### Terminal 1 — Redis (Already Running)

If you used the `-d` flag above, Redis is already running in the background. Otherwise start it here and leave this terminal open.

### Terminal 2 — Start the Publisher

```bash
python -m publisher.binance_publisher
```

This connects to Binance and begins publishing live ticks. You will see output similar to:

```
[INFO] Connected to Binance WebSocket
[INFO] Published tick → price=67244.03  qty=0.012  time=1709001234567
[INFO] Published tick → price=67245.10  qty=0.005  time=1709001234891
```

### Terminal 3 — Start the Aggregator

```bash
python -m aggregator.tick_aggregator
```

The aggregator subscribes and begins buffering ticks. At the end of each minute:

```
[INFO] Minute complete: BTCUSDT:20260227_0003
[INFO] Published BTCUSDT:20260227_0003 → {"open": 67007.2, "high": 67324.94, "low": 67007.2, "close": 67244.03, "volume": 98.78}
[INFO] Appended to output/minute_data.json
```

---

## 7. OHLCV Calculation Logic

For every completed one-minute window, the aggregator computes the following from all ticks received during that minute:

| Field | Calculation | Description |
|---|---|---|
| **Open** | `ticks[0].price` | Price of the first trade in the minute |
| **High** | `max(tick.price for tick in ticks)` | Highest trade price observed |
| **Low** | `min(tick.price for tick in ticks)` | Lowest trade price observed |
| **Close** | `ticks[-1].price` | Price of the last trade in the minute |
| **Volume** | `sum(tick.qty for tick in ticks)` | Total quantity traded across all ticks |

### Aggregation Trigger

Aggregation is **time-boundary driven**, not tick-count driven. The aggregator compares the minute-timestamp of each incoming tick to the currently buffered minute. When a mismatch is detected (i.e., a new minute has started), the previous minute's buffer is flushed and computed.

This approach handles:
- High-frequency periods (many ticks per minute) without memory overflow
- Low-frequency periods (few ticks per minute) without missed windows
- The inherent slight delay between exchange time and local system time

---

## 8. Verifying Aggregated Data

### Check Redis Keys Directly

```bash
# Step 1: Find your Redis container ID
docker ps

# Step 2: Open Redis CLI inside the container
docker exec -it <container_id> redis-cli

# Step 3: List all stored candle keys
KEYS *

# Step 4: Read a specific candle
GET BTCUSDT:20260227_0003
```

### Check the Local Output File

Open `output/minute_data.json` in any text editor or run:

```bash
cat output/minute_data.json
```

---

## 9. Output Format

### Redis Key

**Key pattern:** `BTCUSDT:YYYYMMDD_HHMM`

**Value (JSON string):**
```json
{
  "open": 67007.2,
  "high": 67324.94,
  "low": 67007.2,
  "close": 67244.03,
  "volume": 98.78109
}
```

### Local JSON File (`output/minute_data.json`)

Each completed minute appends one entry to the array:

```json
[
  {
    "key": "BTCUSDT:20260227_0003",
    "data": {
      "open": 67007.2,
      "high": 67324.94,
      "low": 67007.2,
      "close": 67244.03,
      "volume": 98.78109
    }
  },
  {
    "key": "BTCUSDT:20260227_0004",
    "data": {
      "open": 67244.03,
      "high": 67400.00,
      "low": 67200.50,
      "close": 67380.10,
      "volume": 112.34500
    }
  }
]
```

---

## 10. Assignment Requirement Coverage

| Requirement | Status |
|---|---|
| Redis Pub/Sub subscription | ✅ Implemented in `tick_aggregator.py` |
| Real-time tick data received | ✅ Via Binance WebSocket stream |
| Tick parsing (price, volume, timestamp) | ✅ Normalized on publish |
| Minute-wise grouping | ✅ In-memory buffer with timestamp key |
| OHLCV calculation | ✅ Open, High, Low, Close, Volume computed |
| Aggregated data stored in Redis | ✅ Written to `BTCUSDT:YYYYMMDD_HHMM` keys |
| Local file output | ✅ Appended to `output/minute_data.json` |
| Logging throughout pipeline | ✅ Python `logging` module used |
| Documentation | ✅ This README |

---

## 11. Concepts Demonstrated

- **Event-driven architecture** — components react to data events rather than polling
- **Pub/Sub messaging** — publisher and aggregator are fully decoupled via Redis
- **Real-time stream processing** — tick data is processed as it arrives, not batched
- **Stateful buffering** — in-memory state is maintained per time window
- **Time-based aggregation** — boundaries are determined by wall-clock minute transitions
- **WebSocket client handling** — persistent connection with reconnect-safe structure
- **Docker-based infrastructure** — Redis service containerized for portability

---

## 12. Future Enhancements

| Enhancement | Description |
|---|---|
| **Multi-symbol support** | Extend to stream ETH, BNB, and other pairs simultaneously |
| **Async implementation** | Use `asyncio` + `aioredis` for higher throughput |
| **Persistent database** | Store candles in PostgreSQL or SQLite for historical querying |
| **REST API** | Expose a FastAPI endpoint for querying stored candles by symbol and time range |
| **Grafana dashboard** | Visualize live OHLCV data using Grafana + Redis datasource |
| **Docker Compose** | Single `docker-compose.yml` to spin up Redis + publisher + aggregator together |
| **Alert system** | Trigger alerts when price moves exceed a configurable threshold within a minute |
| **Unit tests** | Add pytest coverage for OHLCV computation and tick parsing logic |

---

## 13. Resume Description

> Developed a real-time tick data aggregation system using Binance WebSocket and Redis Pub/Sub in Python. Implemented minute-wise OHLCV candle computation with time-boundary-triggered aggregation, storing results in Redis key-value store and a local JSON file. Demonstrated event-driven stream processing, stateful buffering, and Pub/Sub decoupling architecture on live financial data.

---

## 14. Author

**Ankit Kumar**
AI/ML & Real-Time Systems Enthusiast

---

*This project demonstrates a production-style real-time data pipeline for financial tick aggregation — replicating the candle-generation mechanism used in live trading infrastructure.*
