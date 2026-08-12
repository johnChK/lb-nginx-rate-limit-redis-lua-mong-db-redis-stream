import asyncio

import redis.asyncio as redis
from pymongo import AsyncMongoClient


REDIS_URL = "redis://redis:6379"
MONGO_URL = "mongodb://mongo:27017"

STREAM_NAME = "request_logs"
GROUP_NAME = "log-workers"
CONSUMER_NAME = "worker-1"


redis_client = redis.from_url(
    REDIS_URL,
    decode_responses=True,
)

mongo_client = AsyncMongoClient(MONGO_URL)

db = mongo_client["api_logs"]
logs = db["requests"]


async def create_consumer_group():
    try:
        await redis_client.xgroup_create(
            name=STREAM_NAME,
            groupname=GROUP_NAME,
            id="0",
            mkstream=True,
        )

        print(f"Consumer group '{GROUP_NAME}' created")

    except Exception as e:
        if "BUSYGROUP" in str(e):
            print(f"Consumer group '{GROUP_NAME}' already exists")
        else:
            raise


async def process_message(message_id, data):
    print(f"Received message {message_id}")
    print(data)

    try:
        # Zapis do MongoDB
        result = await logs.insert_one(data)

        print(
            f"Saved to MongoDB: {result.inserted_id}"
        )

        # Potwierdzenie Redisowi, że event został przetworzony
        await redis_client.xack(
            STREAM_NAME,
            GROUP_NAME,
            message_id,
        )

        print(f"ACK: {message_id}")

    except Exception as e:
        print(
            f"ERROR processing {message_id}: {e}"
        )


async def worker():
    await create_consumer_group()

    print("Worker started")
    print(f"Stream: {STREAM_NAME}")
    print(f"Group: {GROUP_NAME}")
    print(f"Consumer: {CONSUMER_NAME}")

    while True:
        try:
            messages = await redis_client.xreadgroup(
                groupname=GROUP_NAME,
                consumername=CONSUMER_NAME,
                streams={
                    STREAM_NAME: ">"
                },
                count=10,
                block=5000,
            )

            if not messages:
                continue

            for stream_name, entries in messages:
                for message_id, data in entries:
                    await process_message(
                        message_id,
                        data,
                    )

        except Exception as e:
            print(f"Worker error: {e}")

            # Nie zabijaj workera przy chwilowej awarii Redis/Mongo
            await asyncio.sleep(2)


async def shutdown():
    await redis_client.aclose()
    await mongo_client.close()


if __name__ == "__main__":
    try:
        asyncio.run(worker())
    except KeyboardInterrupt:
        print("Worker stopped")