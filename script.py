
import time
import asyncio
from typing import List
from fastapi import FastAPI, Query
import httpx

# - /sync_fetch?n=5  -> runs synchronous pipeline fetching n pokemon sequentially
# - /async_fetch?n=5 -> runs asynchronous pipeline fetching n pokemon concurrently
# - /benchmark?n=20  -> runs a simple benchmark comparing sync vs async

POKE_BASE = "https://pokeapi.co/api/v2/pokemon/"

app = FastAPI(title="Poke Async Lab")

# Task 1: synchronous functions
def fetch_pokemon_sync(pokemon_id: int) -> dict:

    url = f"{POKE_BASE}{pokemon_id}"
    r = httpx.get(url, timeout=10.0)  # blocking call
    r.raise_for_status()
    data = r.json()
    # return a small subset to keep payload light
    return {"id": data["id"], "name": data["name"], "height": data["height"]}

def pipeline_sync(ids: List[int]) -> List[dict]:

    results = []
    for i in ids:
        results.append(fetch_pokemon_sync(i))
    return results

# Task 1: asynchronous functions
async def fetch_pokemon_async(client: httpx.AsyncClient, pokemon_id: int) -> dict:

    url = f"{POKE_BASE}{pokemon_id}"
    resp = await client.get(url, timeout=10.0)
    resp.raise_for_status()
    data = resp.json()
    return {"id": data["id"], "name": data["name"], "height": data["height"]}

async def pipeline_async(ids: List[int]) -> List[dict]:

    async with httpx.AsyncClient() as client:
        coros = [fetch_pokemon_async(client, i) for i in ids]
        # gather will run them concurrently on the event loop
        results = await asyncio.gather(*coros, return_exceptions=False)
    return results

# Task 2: FastAPI endpoints
@app.get("/sync_fetch")
def sync_fetch(n: int = Query(5, ge=1, le=200)):

    ids = list(range(1, n + 1))
    t0 = time.perf_counter()
    data = pipeline_sync(ids)
    t1 = time.perf_counter()
    return {"mode": "sync", "n": n, "time_s": round(t1 - t0, 3), "results": data}

@app.get("/async_fetch")
async def async_fetch(n: int = Query(5, ge=1, le=200)):

    ids = list(range(1, n + 1))
    t0 = time.perf_counter()
    data = await pipeline_async(ids)
    t1 = time.perf_counter()
    return {"mode": "async", "n": n, "time_s": round(t1 - t0, 3), "results": data}

# Task 3: Benchmark harness
@app.get("/benchmark")
async def benchmark(n: int = Query(20, ge=1, le=200)):

    ids = list(range(1, n + 1))

    # Sync benchmark (run in threadpool to avoid blocking uvicorn main thread)
    t0 = time.perf_counter()
    loop = asyncio.get_event_loop()
    # Run blocking code in default threadpool executor
    sync_res = await loop.run_in_executor(None, pipeline_sync, ids)
    t1 = time.perf_counter()
    sync_time = t1 - t0

    t2 = time.perf_counter()
    async_res = await pipeline_async(ids)
    t3 = time.perf_counter()
    async_time = t3 - t2

    return {
        "n": n,
        "sync_time_s": round(sync_time, 3),
        "async_time_s": round(async_time, 3),
        "sync_per_item_s": round(sync_time / n, 4),
        "async_per_item_s": round(async_time / n, 4),
    }

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=20)
    parser.add_argument("--mode", choices=["sync", "async", "bench"], default="bench")
    args = parser.parse_args()

    if args.mode == "sync":
        ids = list(range(1, args.n + 1))
        t0 = time.perf_counter()
        res = pipeline_sync(ids)
        t1 = time.perf_counter()
        print("sync:", t1 - t0)
    elif args.mode == "async":
        ids = list(range(1, args.n + 1))
        t0 = time.perf_counter()
        res = asyncio.run(pipeline_async(ids))
        t1 = time.perf_counter()
        print("async:", t1 - t0)
    else:
        print("Running benchmark (sync vs async)...")
        print(asyncio.run(benchmark(args.n)))
