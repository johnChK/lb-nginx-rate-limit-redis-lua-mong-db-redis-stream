import socket
import time
from datetime import datetime, timezone

import redis.asyncio as redis
from fastapi import Depends, FastAPI, HTTPException, Request

app = FastAPI()

redis_client = redis.from_url(
    "redis://redis:6379",
    decode_responses=True,
)

rate_limit_script = redis_client.register_script(
    """
    local count = redis.call("INCR", KEYS[1])

    if count == 1 then
        redis.call("PEXPIRE", KEYS[1], ARGV[1])
    end

    return count
    """
)

def rate_limit(max_requests: int, window_ms: int):
    async def limiter(request: Request):
        ip = request.client.host

        key = f"rate_limit:{ip}"

        count = await rate_limit_script(
            keys=[key],
            args=[window_ms],
        )

        if count > max_requests:
            raise HTTPException(
                status_code=429,
                detail="Too many requests",
            )

    return limiter



@app.middleware("http")
async def log_requests_console(request: Request, call_next):
    start = time.perf_counter()

    response = await call_next(request)

    duration = time.perf_counter() - start

    print(
        f"{request.method} "
        f"{request.url.path} "
        f"{response.status_code} "
        f"{duration * 1000:.2f} ms"
    )

    return response

@app.middleware("http")
async def log_requests(request: Request, call_next):
    start = time.perf_counter()

    response = await call_next(request)

    duration = time.perf_counter() - start

    log_data = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "method": request.method,
        "path": request.url.path,
        "status_code": str(response.status_code),
        "response_time_ms": str(duration * 1000),
        "container": socket.gethostname(),
        "client_ip": request.client.host,
    }

    await redis_client.xadd(
        "request_logs",
        log_data,
    )


    return response

@app.get(
    "/api/data",
    dependencies=[Depends(rate_limit(5, 10_000))],
)
async def get_data():
    return {
        "message": "OK",
        "container": socket.gethostname(),
    }


@app.get("/")
async def hello_world():
    return {
        "message": "Hello World",
        "container": socket.gethostname(),
    }

@app.get("/hello/{name}")
async def hello_name(name: str): 
    return { 
        "message": f"Hello {name}",
        "container": socket.gethostname(), 
    }