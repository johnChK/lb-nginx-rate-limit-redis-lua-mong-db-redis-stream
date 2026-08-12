# FastAPI Load Balancer with Redis Rate Limiting, Redis Streams and MongoDB

A containerized backend architecture demonstrating how to combine **FastAPI**, **Nginx**, **Redis**, **Redis Lua scripts**, **Redis Streams**, and **MongoDB** to build a horizontally scalable API with distributed rate limiting and asynchronous request logging.

The project is primarily educational and is designed to demonstrate several backend architecture patterns that are commonly used in production systems.

---

## Architecture

```text
                         Client
                           │
                           │ HTTP :8000
                           ▼
                    ┌──────────────┐
                    │    Nginx     │
                    │ Load Balancer│
                    └──────┬───────┘
                           │
              ┌────────────┼────────────┐
              │            │            │
              ▼            ▼            ▼
        ┌──────────┐ ┌──────────┐ ┌──────────┐
        │   API 1  │ │   API 2  │ │   API 3  │
        │ FastAPI  │ │ FastAPI  │ │ FastAPI  │
        └─────┬────┘ └─────┬────┘ └─────┬────┘
              │            │            │
              │            │            │
              └────────────┼────────────┘
                           │
                           ▼
                    ┌──────────────┐
                    │    Redis     │
                    │              │
                    │ Rate Limit   │
                    │ Lua Script   │
                    │              │
                    │ Redis Stream  │
                    └──────┬───────┘
                           │
                           │ XREADGROUP
                           ▼
                    ┌──────────────┐
                    │    Worker    │
                    │              │
                    │ Redis Stream  │
                    │   Consumer   │
                    └──────┬───────┘
                           │
                           │ insert_one()
                           ▼
                    ┌──────────────┐
                    │   MongoDB    │
                    │              │
                    │   api_logs   │
                    │   requests   │
                    └──────────────┘
Project Overview

The application exposes a simple FastAPI API running in three separate containers.

Nginx acts as the entry point and distributes incoming HTTP requests between the three API containers.

Redis provides two different responsibilities:

Distributed rate limiting
Redis Streams for asynchronous request logging

MongoDB stores request logs.

A dedicated worker consumes events from the Redis Stream and writes them to MongoDB.

Components
FastAPI

The API is implemented using FastAPI.

Three identical API containers are running:

api1
api2
api3

Each container exposes port:

8000

The container hostname is returned by the API so that load balancing can be easily observed.

Example response:

{
  "message": "Hello World",
  "container": "api1"
}

A subsequent request may return:

{
  "message": "Hello World",
  "container": "api2"
}

This demonstrates that Nginx is distributing traffic between the API instances.

Nginx Load Balancer

Nginx is used as a reverse proxy and load balancer.

Configuration:

events {}

http {
    upstream fastapi {
        server api1:8000;
        server api2:8000;
        server api3:8000;
    }

    server {
        listen 8000;

        location / {
            proxy_pass http://fastapi;
        }
    }
}

The client only communicates with:

http://localhost:8000

Nginx forwards requests internally to:

api1:8000
api2:8000
api3:8000

The API containers are not directly exposed to the host.

Redis Rate Limiting

The /api/data endpoint is protected by a rate limiter.

Current configuration:

rate_limit(5, 10_000)

This means:

5 requests
within
10 seconds

After exceeding the limit, the API returns:

429 Too Many Requests

Example:

{
  "detail": "Too many requests"
}
Why Redis?

The API runs in three separate containers.

If the rate limit were stored in Python memory:

requests = {}

each API container would maintain its own counter.

For example:

api1 → 5 requests
api2 → 5 requests
api3 → 5 requests

This would effectively allow more requests than intended.

Redis provides a shared state:

              ┌─────────┐
              │  Redis  │
              └────┬────┘
                   │
        ┌──────────┼──────────┐
        │          │          │
       API1       API2       API3

All API containers use the same Redis instance.

Redis Lua Script

The rate limiter uses a Redis Lua script:

local count = redis.call("INCR", KEYS[1])

if count == 1 then
    redis.call("PEXPIRE", KEYS[1], ARGV[1])
end

return count

The script performs:

Increment the request counter
Set the expiration time when the key is created
Return the current request count

The operations are executed atomically by Redis.

This avoids race conditions that could occur if INCR and PEXPIRE were executed as separate Redis commands.

Redis Streams

Request logging is implemented using Redis Streams.

After each request, FastAPI creates a log event:

log_data = {
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "method": request.method,
    "path": request.url.path,
    "status_code": str(response.status_code),
    "response_time_ms": str(duration * 1000),
    "container": socket.gethostname(),
    "client_ip": request.client.host,
}

The event is published to:

request_logs

using:

await redis_client.xadd(
    "request_logs",
    log_data,
)

The API does not write directly to MongoDB.

Instead:

FastAPI
   │
   │ XADD
   ▼
Redis Stream
   │
   ▼
Worker
   │
   │ insert_one()
   ▼
MongoDB

This separates request processing from log persistence.

Why Redis Streams?

Using Redis Streams provides an event-driven architecture.

The API can publish a log event without waiting for MongoDB to complete the database operation.

This has several advantages:

API and database are decoupled
Logging can be processed asynchronously
Temporary MongoDB failures do not immediately affect API processing
Multiple consumers can process events
Consumer groups provide message tracking
Events can remain in Redis until processed
Worker

The worker is implemented in worker.py.

The worker creates a Redis Consumer Group:

Stream:
request_logs

Consumer Group:
log-workers

Consumer:
worker-1

The worker reads events using:

await redis_client.xreadgroup(...)

Each event is then written to MongoDB:

result = await logs.insert_one(data)

After a successful MongoDB insert, the worker acknowledges the message:

await redis_client.xack(
    STREAM_NAME,
    GROUP_NAME,
    message_id,
)

The processing flow is therefore:

Redis Stream
     │
     ▼
 XREADGROUP
     │
     ▼
 Worker
     │
     ▼
 MongoDB
     │
     ▼
   XACK

The important part is that the message is acknowledged after MongoDB successfully stores it.

MongoDB

MongoDB stores request logs in:

Database:
api_logs

Collection:
requests

Each request produces a document similar to:

{
  "timestamp": "2026-08-12T10:15:30.123456+00:00",
  "method": "GET",
  "path": "/hello/Janusz",
  "status_code": "200",
  "response_time_ms": "1.42",
  "container": "api1",
  "client_ip": "172.20.0.1"
}
API Endpoints
Health / Hello World
GET /

Example:

curl http://localhost:8000/

Response:

{
  "message": "Hello World",
  "container": "api1"
}
Hello with Name
GET /hello/{name}

Example:

curl http://localhost:8000/hello/Janusz

Response:

{
  "message": "Hello Janusz",
  "container": "api2"
}
Rate Limited Endpoint
GET /api/data

Example:

curl http://localhost:8000/api/data

The endpoint allows:

5 requests / 10 seconds

After exceeding the limit:

HTTP/1.1 429 Too Many Requests
Project Structure
.
├── Dockerfile
├── docker-compose.yaml
├── nginx.conf
├── main.py
├── worker.py
├── pyproject.toml
├── uv.lock
├── .dockerignore
└── README.md
Requirements

The project requires:

Docker
Docker Compose
Git

The application itself does not need Python or Redis/MongoDB installed directly on the host because they run inside Docker containers.

The Python environment inside the containers is managed using uv.

Running the Project

Clone the repository:

git clone <YOUR_REPOSITORY_URL>

Enter the project directory:

cd <PROJECT_DIRECTORY>

Build the containers:

docker compose build

Start the application:

docker compose up

Or run it in detached mode:

docker compose up -d
Check Running Containers
docker compose ps

Expected services:

api1
api2
api3
nginx
redis
mongo
worker

Example:

NAME        STATUS
api1        Up
api2        Up
api3        Up
nginx       Up
redis       Up
mongo       Up
log-worker  Up
Testing the Load Balancer

Run the following command multiple times:

curl http://localhost:8000/

You should see different containers responding:

{
  "message": "Hello World",
  "container": "api1"
}

Then:

{
  "message": "Hello World",
  "container": "api2"
}

Then:

{
  "message": "Hello World",
  "container": "api3"
}

This demonstrates that Nginx is distributing requests across the API containers.

Testing Rate Limiting

Run:

for i in {1..10}; do
    curl -i http://localhost:8000/api/data
done

The first five requests should return:

200 OK

After the limit is exceeded:

429 Too Many Requests

The limit resets after 10 seconds.

Inspect Redis

Open a Redis CLI:

docker exec -it redis redis-cli

Check Redis keys:

KEYS *

You may see rate limiting keys such as:

rate_limit:172.20.0.1
Inspect Redis Stream

To inspect the request log stream:

docker exec -it redis redis-cli

Then:

XRANGE request_logs - +

You should see request events:

timestamp
2026-08-12T10:15:30.123456+00:00
method
GET
path
/hello/Janusz
status_code
200
response_time_ms
1.42
container
api1
client_ip
172.20.0.1
Inspect Redis Consumer Groups

Check consumer groups:

XINFO GROUPS request_logs

You should see:

log-workers

You can also inspect the stream:

XINFO STREAM request_logs
Inspect MongoDB

Open MongoDB shell:

docker exec -it <mongo-container-name> mongosh

Check databases:

show dbs

Select the logging database:

use api_logs

Check collections:

show collections

Expected:

requests

Query logs:

db.requests.find()

For formatted output:

db.requests.find().pretty()

Get the newest logs:

db.requests.find().sort({ _id: -1 }).limit(10)
Inspect MongoDB Logs from the Container

You can also inspect the MongoDB container logs:

docker compose logs mongo

Follow the logs:

docker compose logs -f mongo
Inspect Worker Logs

The worker is responsible for consuming Redis Stream events and writing them to MongoDB.

View worker logs:

docker compose logs worker

Follow the logs:

docker compose logs -f worker

Example:

Worker started
Stream: request_logs
Group: log-workers
Consumer: worker-1

Received message 175499...
Saved to MongoDB: 68...
ACK: 175499...
Inspect API Logs

To see logs from all API containers:

docker compose logs api1 api2 api3

Or follow them:

docker compose logs -f api1 api2 api3
Inspect Nginx Logs
docker compose logs nginx

Follow the logs:

docker compose logs -f nginx

Example:

172.20.0.1 - - [12/Aug/2026:10:15:30 +0000]
"GET /hello/Janusz HTTP/1.1" 200
Stop the Application
docker compose down

This stops and removes the containers and network created by Compose.

Rebuild the Application

After changing Python code:

docker compose down
docker compose up --build

Or:

docker compose build --no-cache
docker compose up

--no-cache forces Docker to rebuild every image layer.

Useful Docker Commands

List all containers:

docker ps

List all containers, including stopped ones:

docker ps -a

Follow container logs:

docker logs -f <container>

Open a shell inside a container:

docker exec -it <container> sh

Stop a specific container:

docker stop <container>

Remove a container:

docker rm <container>
Docker Compose Services

The application consists of the following services:

Service	Technology	Purpose
api1	FastAPI	API instance
api2	FastAPI	API instance
api3	FastAPI	API instance
nginx	Nginx	Reverse proxy / load balancer
redis	Redis	Rate limiting and Redis Streams
worker	Python	Redis Stream consumer
mongo	MongoDB	Persistent request logs
Data Flow
Normal API Request
Client
  │
  ▼
Nginx :8000
  │
  ├──────► api1
  │
  ├──────► api2
  │
  └──────► api3
Rate Limited Request
Client
  │
  ▼
FastAPI
  │
  ▼
Redis Lua Script
  │
  ├── INCR
  │
  ├── PEXPIRE
  │
  └── return count
  │
  ▼
FastAPI
  │
  ├── count <= limit → 200
  │
  └── count > limit  → 429
Request Logging
FastAPI
   │
   │ XADD
   ▼
Redis Stream
request_logs
   │
   │ XREADGROUP
   ▼
Worker
   │
   │ insert_one()
   ▼
MongoDB
   │
   ▼
api_logs.requests
Why This Architecture?

This project demonstrates an evolution from a simple FastAPI application toward a more distributed architecture.

A basic application could simply look like:

Client → FastAPI → MongoDB

This creates stronger coupling between request processing and database operations.

The current architecture separates these responsibilities:

Client
  ↓
Nginx
  ↓
FastAPI
  ↓
Redis Stream
  ↓
Worker
  ↓
MongoDB

This makes it possible to scale individual components independently.

For example, additional workers could be introduced:

                 Redis Stream
                      │
          ┌───────────┼───────────┐
          │           │           │
          ▼           ▼           ▼
       Worker 1    Worker 2    Worker 3
          │           │           │
          └───────────┼───────────┘
                      ▼
                   MongoDB
Technologies
Python
FastAPI
Uvicorn
uv
Docker
Docker Compose
Nginx
Redis
Redis Lua
Redis Streams
MongoDB
PyMongo
Future Improvements

Possible future extensions of the project include:

Redis Stream pending message recovery
Multiple Redis Stream consumers
Worker horizontal scaling
Dead Letter Queue
Retry mechanism
Redis persistence
MongoDB indexes for request logs
Structured JSON logging
Prometheus metrics
Grafana dashboards
Nginx health checks
API health/readiness endpoints
Docker healthchecks
Authentication
HTTPS
Centralized configuration using environment variables
Secrets management
Kubernetes deployment
RabbitMQ implementation
Apache Kafka implementation
Learning Goals

This project can be used to learn and experiment with:

Horizontal scaling
Reverse proxies
Load balancing
Distributed rate limiting
Atomic Redis operations
Lua scripting
Event-driven architecture
Message streams
Consumer groups
Asynchronous processing
NoSQL databases
Docker networking
Microservice-style architectures
License

This project is intended for educational and experimental purposes.

---

# Author

**Janusz**

This project was created by **Janusz** as a practical exploration of distributed backend architecture and modern Python technologies.

The main focus of the project is understanding how individual components can work together to build a scalable and asynchronous API architecture.

### Areas of interest

- Python & FastAPI
- Distributed systems
- Docker & containerization
- Nginx & load balancing
- Redis & Redis Streams
- Event-driven architecture
- MongoDB
- Backend scalability

---

## Contact

GitHub: [@johnChK](https://github.com/johnChK)