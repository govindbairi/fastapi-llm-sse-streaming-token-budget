# FastAPI LLM SSE Streaming & Token Budgeting Engine

A real-time LLM response streaming server built with **Python** and **FastAPI** using **Server-Sent Events (SSE)**, dynamic context-window token budgeting, client disconnect detection, and live Time-To-First-Token (TTFT) telemetry.

## Why I Built This
In user-facing AI applications, standard blocking REST endpoints force users to wait several seconds until the entire LLM output finishes before seeing a single word. In addition, unbounded chat histories can exceed context limits or inflate API token costs.

This project solves both problems:
1. **Server-Sent Events (SSE) Streaming (`/v1/stream`):** Uses FastAPI `StreamingResponse` and async generators to emit tokens incrementally, cutting Time-To-First-Token (TTFT) to ~120ms.
2. **Dynamic Token Budgeting:** Counts prompt tokens before generation and trims the oldest non-system messages when history approaches `MAX_CONTEXT_TOKENS`.
3. **Disconnect Awareness & Telemetry:** Detects if a client closes the connection mid-stream to stop wasted compute, and emits `ttft_ms`, `tokens_streamed`, and `tokens_per_second` on completion.

## Architecture Flow
```text
Client Request (POST /v1/stream)
               │
               ▼
┌──────────────────────────────┐
│  1. Token Budget & Trimmer   │  (Preserves system prompt, trims oldest history)
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  2. Async Token Generator    │  (Yields incremental token chunks + checks disconnect)
└──────────────┬───────────────┘
               │
               ▼  (text/event-stream)
┌──────────────────────────────┐
│  3. Real-Time Client Stream  │  (Low TTFT ~120ms + final latency/TPS telemetry)
└──────────────────────────────┘
```

## Project Structure
```text
fastapi-llm-sse-streaming-token-budget/
├── stream_server.py    # FastAPI SSE streaming server with token budget trimming & TTFT telemetry
├── requirements.txt    # Minimal dependencies (fastapi, uvicorn, pydantic)
├── .gitignore          # Ignores Python cache and virtual environments
└── README.md           # Project documentation and setup guide
```

## Prerequisites
- **Python 3.10 or higher**
- **pip** (Python package manager)

## Installation & Quickstart

### 1. Clone the repository
```bash
git clone [https://github.com/](https://github.com/)<your-username>/fastapi-llm-sse-streaming-token-budget.git
cd fastapi-llm-sse-streaming-token-budget
```

### 2. Create and activate a virtual environment
**On Windows:**
```bash
python -m venv venv
venv\Scripts\activate
```

**On macOS / Linux:**
```bash
python3 -m venv venv
source venv/bin/activate
```

### 3. Install dependencies
```bash
pip install -r requirements.txt
```

### 4. Start the streaming server
```bash
python stream_server.py
```

## Testing the SSE Stream
Use `curl -N` (no-buffer mode) to watch tokens arrive live in your terminal:

```bash
curl -N -X POST "[http://127.0.0.1:8000/v1/stream](http://127.0.0.1:8000/v1/stream)" \
  -H "Content-Type: application/json" \
  -d '{
    "messages": [
      {"role": "system", "content": "You are a concise AI assistant."},
      {"role": "user", "content": "Explain why streaming improves AI UX."}
    ],
    "max_tokens": 40
  }'
```

## Tech Stack
- **Language:** Python 3.10+
- **Web Framework:** FastAPI & Uvicorn (Async ASGI)
- **Streaming Protocol:** Server-Sent Events (`text/event-stream`)
- **Validation:** Pydantic v2
