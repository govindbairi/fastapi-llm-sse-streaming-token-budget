import asyncio
import json
import os
import re
import time
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

APP_NAME = os.getenv("APP_NAME", "LLM SSE Streaming & Token Budget Engine")
MAX_CONTEXT_TOKENS = int(os.getenv("MAX_CONTEXT_TOKENS", "120"))
MAX_OUTPUT_TOKENS = int(os.getenv("MAX_OUTPUT_TOKENS", "80"))

app = FastAPI(title=APP_NAME)


class Message(BaseModel):
    role: str = Field(..., pattern="^(system|user|assistant)$")
    content: str = Field(..., min_length=1)


class StreamChatRequest(BaseModel):
    messages: list[Message] = Field(..., min_length=1)
    max_tokens: int = Field(default=60, ge=10, le=MAX_OUTPUT_TOKENS)


# 1. Lightweight Token Estimator (~1 token per word/punctuation unit)
def count_tokens(text: str) -> int:
    return len(re.findall(r"\w+|[^\w\s]", text))


# 2. Dynamic Context Window Budget & Sliding History Trimmer
def enforce_token_budget(messages: list[Message], max_input_tokens: int) -> tuple[list[dict], int, int]:
    system_msgs = [m.model_dump() for m in messages if m.role == "system"]
    chat_msgs = [m.model_dump() for m in messages if m.role != "system"]

    used_tokens = sum(count_tokens(m["content"]) for m in system_msgs)
    kept_history = []
    trimmed_count = 0

    # Keep most recent messages first within remaining token budget
    for msg in reversed(chat_msgs):
        msg_tokens = count_tokens(msg["content"])
        if used_tokens + msg_tokens <= max_input_tokens:
            kept_history.insert(0, msg)
            used_tokens += msg_tokens
        else:
            trimmed_count += 1

    return system_msgs + kept_history, used_tokens, trimmed_count


# 3. Async Token Generator with TTFT & Disconnect Awareness
async def sse_token_generator(request: Request, budgeted_messages: list[dict], input_tokens: int, trimmed: int, max_tokens: int):
    req_start = time.perf_counter()

    # Emit initial budget metadata event
    meta_event = {
        "event": "budget_checked",
        "input_tokens_used": input_tokens,
        "max_context_tokens": MAX_CONTEXT_TOKENS,
        "trimmed_messages": trimmed,
    }
    yield f"data: {json.dumps(meta_event)}\n\n"

    # Simulated model inference latency before first token
    await asyncio.sleep(0.10)

    latest_user_prompt = budgeted_messages[-1]["content"]
    sample_response = (
        f"Streaming response for '{latest_user_prompt}': "
        "Server-Sent Events deliver tokens immediately as they are generated, "
        "keeping Time-To-First-Token low while token budgeting prevents context overflow."
    )
    tokens = sample_response.split(" ")[:max_tokens]

    first_token_ms = None
    streamed_count = 0

    for idx, token in enumerate(tokens):
        # Stop generating immediately if the client disconnects
        if await request.is_disconnected():
            break

        if idx == 0:
            first_token_ms = round((time.perf_counter() - req_start) * 1000, 2)

        streamed_count += 1
        chunk = {
            "event": "token",
            "index": idx,
            "content": token + " ",
        }
        yield f"data: {json.dumps(chunk)}\n\n"
        await asyncio.sleep(0.04)

    total_ms = round((time.perf_counter() - req_start) * 1000, 2)
    tokens_per_sec = round((streamed_count / (total_ms / 1000)), 2) if total_ms > 0 else 0.0

    done_event = {
        "event": "done",
        "ttft_ms": first_token_ms,
        "total_latency_ms": total_ms,
        "tokens_streamed": streamed_count,
        "tokens_per_second": tokens_per_sec,
    }
    yield f"data: {json.dumps(done_event)}\n\n"


@app.post("/v1/stream")
async def stream_chat(payload: StreamChatRequest, request: Request):
    budgeted_msgs, input_tokens, trimmed = enforce_token_budget(
        payload.messages,
        max_input_tokens=MAX_CONTEXT_TOKENS,
    )
    return StreamingResponse(
        sse_token_generator(request, budgeted_msgs, input_tokens, trimmed, payload.max_tokens),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8000"))
    uvicorn.run("stream_server:app", host="0.0.0.0", port=port)
