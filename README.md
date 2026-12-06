# E-Commerce Microservices

A local-development e-commerce sample demonstrating separate .NET APIs, SQL persistence, asynchronous order processing with Kafka, an API gateway, and a live dashboard for exercising and observing the system.

## At a glance

- **UserService** creates and lists customers; customer creation publishes `UserCreatedEvent`.
- **InventoryService** creates products, reads inventory, restocks products, and reserves stock for orders. Product creation publishes `ProductCreatedEvent`.
- **OrderService** accepts orders immediately as `Pending`; stock reservation and the final order status are asynchronous.
- **ApiGateway** uses YARP to route HTTP API traffic to the three services.
- **ECommerceDashboard** provides forms, inventory/order views, and a live Kafka event stream.
- **Kafka** runs in KRaft mode with Kafka UI using Docker Compose.
- Each API uses its own SQL Server LocalDB database and Windows Integrated Security in the checked-in local settings.

## Architecture

```mermaid
flowchart LR
	Browser[Browser]
	Dashboard[ECommerceDashboard<br/>localhost:5112]
	Gateway[ApiGateway · YARP<br/>localhost:5111]
	User[UserService<br/>localhost:5276]
	Inventory[InventoryService<br/>localhost:5278]
	Order[OrderService<br/>localhost:5275]
	UserDb[(UserDb<br/>SQL Server LocalDB)]
	InventoryDb[(InventoryDb<br/>SQL Server LocalDB)]
	OrderDb[(OrderDb<br/>SQL Server LocalDB)]
	Kafka[(Apache Kafka<br/>KRaft · localhost:9092)]
	KafkaUi[Kafka UI<br/>localhost:8080]

	Browser --> Dashboard
	Dashboard -->|REST requests| Gateway
	Gateway -->|/api/users| User
	Gateway -->|/api/inventory| Inventory
	Gateway -->|/api/orders| Order
	User --> UserDb
	Inventory --> InventoryDb
	Order --> OrderDb
	UserDb -. outbox publisher .-> Kafka
	OrderDb -. outbox publisher .-> Kafka
	InventoryDb -. outbox publisher .-> Kafka
	Kafka -->|order-events| Inventory
	Kafka -->|inventory-events| Order
	Dashboard -. read-only SSE consumer .-> Kafka
	KafkaUi -. inspect topics/messages .-> Kafka
```

The dashed database-to-Kafka paths represent each service's **outbox relay**. The relay is not a separate service: each API hosts the shared `OutboxPublisherWorker<TDbContext>` as a background worker. It polls that service's database for pending outbox rows and publishes them to Kafka. Kafka delivery is asynchronous, so an API response can precede the corresponding event appearing in the dashboard.

## Architecture and design patterns

| Pattern | How this solution uses it |
|---|---|
| **Microservices architecture** | UserService, InventoryService, and OrderService are separately hosted APIs with service-specific data stores and responsibilities. |
| **API Gateway** | YARP exposes one HTTP entry point and routes user, inventory, and order paths to their owning services. |
| **Rate limiting** | ASP.NET Core applies an in-memory token bucket per client IP at the gateway, protecting all proxied API routes with a bounded burst and HTTP 429 responses when the allowance is exhausted. |
| **Event-driven architecture** | Services exchange integration events asynchronously through Kafka topics instead of making synchronous service-to-service calls for order processing. |
| **Transactional Outbox** | Each service saves a business change and its outgoing event record in the same local database transaction. Its hosted outbox relay later publishes pending records to Kafka; SQL Server and Kafka are not coordinated with two-phase commit. |
| **Idempotent Consumer** | InventoryService and OrderService record processed event IDs in `ProcessedEvents` to recognize duplicate deliveries and avoid repeating event effects. Delivery is still at least once, not globally exactly once. |
| **Choreography-based Saga** | Order processing is coordinated by events: OrderService publishes `OrderCreatedEvent`, InventoryService reserves or rejects stock, and OrderService confirms or cancels the order from the reply event. There is no central saga orchestrator. |
| **Dependency Injection** | ASP.NET Core DI supplies DbContexts, Kafka producers, and hosted background consumers/publishers to endpoints and services. |

### Outbox relay and transaction boundaries

Each of `UserService`, `InventoryService`, and `OrderService` registers the shared `OutboxPublisherWorker<TDbContext>` as a hosted background service. The worker runs inside its service process and uses that service's database context and Kafka producer. Although all three databases have an `OutboxMessages` table, there is no central worker querying them all. The generic `TDbContext` type in each registration determines which database that worker reads:

| Service registration | Database table read by that worker |
|---|---|
| `OutboxPublisherWorker<UserDbContext>` | `UserDb.OutboxMessages` |
| `OutboxPublisherWorker<InventoryDbContext>` | `InventoryDb.OutboxMessages` |
| `OutboxPublisherWorker<OrderDbContext>` | `OrderDb.OutboxMessages` |

Each service's database connection string configures its DbContext. The worker resolves that context from dependency injection, so it only queries its own database and updates those same outbox rows after publishing.

### How `OutboxPublisherWorker` works

1. An API handler saves the business change and its `OutboxMessage` row together in one database save. The row contains the Kafka topic, message key, event type, payload, and creation time. `ProcessedOnUtc` is initially empty, meaning the event still needs publishing.
2. Every service's worker wakes about once per second, creates a database scope, resolves its own DbContext, and selects up to 20 unprocessed rows from that context's `OutboxMessages` table in creation-time order.
3. For each row, it publishes the payload to the row's Kafka topic, using the row's key and adding the event type as a Kafka header. It waits for Kafka's producer result before proceeding.
4. After Kafka confirms a publish, the worker sets `ProcessedOnUtc` and clears the row's previous error value. Once the selected rows have all been published, it saves those status changes to the database.
5. If an operation throws, the worker logs the error and tries again on its next polling cycle. Rows whose completion marker was not saved remain eligible to be published again.

This implementation does **not** use a separate relay microservice or distributed two-phase commit (2PC). The business update and event intent are saved atomically in the service's SQL database; Kafka publication happens afterward. This prevents losing the event intent when Kafka is unavailable, but it does not make the database write and Kafka publish one distributed transaction. An API may succeed before its event reaches Kafka.

Delivery is **at least once**, not exactly once. The worker saves completion markers after publishing a batch. If Kafka accepted a message but a later publish in that batch fails, or the service stops before the marker is saved, a previously published message may be sent again. Consumers should therefore be idempotent; InventoryService and OrderService use processed-event tracking for that purpose. This can prevent duplicate business effects, but is not a cross-database/Kafka atomic transaction.

**Patterns not currently implemented:** endpoints use EF Core DbContexts directly rather than a dedicated Repository layer. The codebase is not structured as full CQRS with separate read/write models or pipelines; it has distinct endpoints but shares the same persistence model.

## Projects and responsibilities

| Project | Responsibility | Main persisted data / behavior |
|---|---|---|
| `ApiGateway` | YARP reverse proxy, dashboard CORS policy, and per-client rate limiting | Routes `/api/users/**`, `/api/orders/**`, `/api/inventory/**` to their API services; `GET /health` |
| `UserService` | Customer API and `UserCreatedEvent` producer | `Users`, `OutboxMessages` |
| `InventoryService` | Product and stock API; order-event consumer; inventory-event producer | `Products`, `OutboxMessages`, `ProcessedEvents` |
| `OrderService` | Order API and inventory-reply consumer | `Orders`, `OutboxMessages`, `ProcessedEvents` |
| `Shared.Contracts` | Integration-event records, outbox records, generic outbox publisher worker | Shared Kafka message contracts and publishing behavior |
| `ECommerceDashboard` | Browser UI and independent Kafka observer | Calls the gateway; displays new Kafka messages over Server-Sent Events (SSE) |

## Technology

- .NET 11 / ASP.NET Core minimal APIs
- Entity Framework Core 11 with SQL Server provider
- SQL Server LocalDB for the current Windows local-development configuration
- Apache Kafka 3.9 in KRaft mode; no ZooKeeper
- Confluent.Kafka client
- YARP reverse proxy
- Plain HTML, CSS, and JavaScript dashboard hosted by ASP.NET Core
- Docker Compose starts Kafka and Kafka UI; it does **not** start SQL Server

## Local endpoints

| Component | URL | Notes |
|---|---|---|
| Dashboard | <http://localhost:5112> | Create customers/products, restock, place orders, view status and live events |
| API Gateway | <http://localhost:5111> | Public local API entry point |
| UserService | <http://localhost:5276> | Direct service endpoint |
| OrderService | <http://localhost:5275> | Direct service endpoint |
| InventoryService | <http://localhost:5278> | Direct service endpoint |
| Kafka UI | <http://localhost:8080> | Browse Kafka cluster, topics, and messages |
| Kafka external listener | `localhost:9092` | Used by locally running .NET services and dashboard |

Each API service and the gateway has a `GET /health` route. API services expose OpenAPI JSON at `/openapi/v1.json` in Development.

## API gateway rate limiting

The API Gateway uses ASP.NET Core's built-in token-bucket rate limiter for requests routed through YARP. Each client IP address gets a bucket with capacity for 60 requests; 60 tokens are replenished every minute. This allows short bursts while limiting sustained traffic. Requests are not queued: once the bucket is empty, the gateway returns `429 Too Many Requests`, a JSON message, and a `Retry-After` header. The gateway `/health` endpoint is excluded so health probes continue to work during traffic spikes.

The limit applies to all routes through the gateway, including user, order, inventory, and DLQ admin APIs. Calls made directly to the individual service ports bypass gateway rate limiting; use the gateway as the client-facing entry point. The current limiter is in-memory and per gateway process, so multiple gateway replicas each maintain separate limits. For a distributed or production deployment, enforce a shared limit at the edge/API management layer or use a distributed rate-limiting store, and configure trusted forwarded headers before partitioning on client IP behind a proxy.

## Run locally

### Prerequisites

- Windows with .NET 11 SDK and Visual Studio 2026 (or the .NET CLI)
- Docker Desktop running with Linux containers enabled
- SQL Server LocalDB installed (`sqllocaldb info MSSQLLocalDB` should list the instance)

### 1. Start Kafka and Kafka UI

From the repository root:

```powershell
docker compose up -d
docker compose ps
```

Kafka is available to local processes at `localhost:9092`; Kafka UI is at <http://localhost:8080>. Compose stores Kafka data in the `kafka_data` named volume.

### 2. Start the APIs and gateway

In Visual Studio, configure `UserService`, `InventoryService`, `OrderService`, and `ApiGateway` as multiple startup projects and start them with **F5**. Alternatively, start each project in its own terminal using its `http` launch profile:

```powershell
dotnet run --project .\UserService\UserService.csproj --launch-profile http
dotnet run --project .\InventoryService\InventoryService.csproj --launch-profile http
dotnet run --project .\OrderService\OrderService.csproj --launch-profile http
dotnet run --project .\ApiGateway\ApiGateway.csproj --launch-profile http
```

The three APIs use Windows Integrated Security and create their local databases/tables at startup via EF Core `EnsureCreated`. The Windows account running the services must be allowed to connect to LocalDB. The current connection strings target `(localdb)\MSSQLLocalDB`; update each service's `ConnectionStrings:DefaultConnection` if you use a different local SQL Server instance.

### 3. Start the dashboard

Start the `ECommerceDashboard` project with its `http` profile, or run:

```powershell
dotnet run --project .\ECommerceDashboard\ECommerceDashboard.csproj --launch-profile http
```

Open <http://localhost:5112>. The dashboard sends browser API requests to the gateway at `http://localhost:5111`; the gateway allows the dashboard's local origin. The dashboard's Kafka consumer runs in the dashboard process and connects to `localhost:9092`.

The dashboard lets you create customers and products, restock products, submit orders, refresh user/inventory/order data, and follow asynchronous order status from Pending to Confirmed or Cancelled. Its event stream displays messages received after it connects, including topic, event type, key, payload, partition, and offset. It is an observer with a unique consumer group, starts at Kafka's latest offsets, and does not commit offsets; use Kafka UI at <http://localhost:8080> to inspect older messages. The dashboard also lists `inventory-events-dlq` records and provides Development-only replay controls; see [DLQ recovery](#e-inventory-reply-poison-message-and-dlq-recovery) for behavior and cautions.

### 4. Check service health

```powershell
Invoke-RestMethod http://localhost:5111/health
Invoke-RestMethod http://localhost:5276/health
Invoke-RestMethod http://localhost:5275/health
Invoke-RestMethod http://localhost:5278/health
Invoke-RestMethod http://localhost:5112/health
```

Each responds with `{"status":"healthy"}` when that process is running. This is a process liveness check; it does not prove that downstream dependencies are healthy.

## API reference

All paths below are exposed through the gateway at `http://localhost:5111` and directly by each service.

| Method | Route | Behavior |
|---|---|---|
| `GET` | `/api/users` | List users |
| `GET` | `/api/users/{id}` | Get one user |
| `POST` | `/api/users` | Create user; saves a `UserCreatedEvent` outbox row |
| `GET` | `/api/inventory` | List products and current stock |
| `GET` | `/api/inventory/{id}` | Get one product |
| `POST` | `/api/inventory` | Create product and initial stock; saves a `ProductCreatedEvent` outbox row |
| `POST` | `/api/inventory/{id}/stock` | Add stock to a product; currently does not emit a Kafka event |
| `GET` | `/api/orders` | List orders |
| `GET` | `/api/orders/{id}` | Get order and current status |
| `POST` | `/api/orders` | Create a Pending order and save its `OrderCreatedEvent` outbox row |

### Example: create a customer and product, then order two units

```powershell
$base = 'http://localhost:5111'
$suffix = [guid]::NewGuid().ToString('N')

$user = Invoke-RestMethod -Method Post -Uri "$base/api/users" -ContentType 'application/json' -Body (@{
  fullName = 'Sample Customer'
  email = "sample-$suffix@example.test"
} | ConvertTo-Json)

$product = Invoke-RestMethod -Method Post -Uri "$base/api/inventory" -ContentType 'application/json' -Body (@{
  name = 'Sample Product'
  initialStock = 5
} | ConvertTo-Json)

$order = Invoke-RestMethod -Method Post -Uri "$base/api/orders" -ContentType 'application/json' -Body (@{
  userId = $user.id
  productId = $product.id
  quantity = 2
} | ConvertTo-Json)

# Order creation returns immediately; poll until inventory processing updates it.
Start-Sleep -Seconds 3
Invoke-RestMethod "$base/api/orders/$($order.id)"
Invoke-RestMethod "$base/api/inventory/$($product.id)"
```

A successful order eventually becomes `Confirmed`; available stock decreases by the ordered quantity. The exact processing delay depends on local service and Kafka load.

## Kafka topics and events

| Topic | Producer | Consumer(s) | Event types |
|---|---|---|---|
| `user-events` | UserService outbox worker | Dashboard observer | `UserCreatedEvent` |
| `order-events` | OrderService outbox worker | InventoryService, dashboard observer | `OrderCreatedEvent` |
| `inventory-events` | InventoryService outbox worker | OrderService reply consumer, dashboard observer | `ProductCreatedEvent`, `StockReservedEvent`, `StockFailedEvent` |
| `inventory-events-dlq` | OrderService reply consumer | Dashboard observer and Development-only replay API | `DeadLetterMessage` envelope containing original inventory event and failure metadata |

Outbox messages use the entity/order ID as their Kafka key and include an `event-type` Kafka header. The dashboard displays topic, event type, payload, partition, and offset for messages received during its current session.

The dashboard consumer uses a unique group ID, starts at the latest offsets, and does not commit offsets. It is an observer and does not compete with the service consumers. It also listens to `inventory-events-dlq`; the dashboard lists DLQ records and provides a replay action in Development. To inspect earlier records, use Kafka UI at <http://localhost:8080>.

### Purpose of `inventory-events-dlq`

`inventory-events-dlq` is the dead-letter topic for inventory replies that the `OrderService` could not process after its configured retries. It separates poison or repeatedly failing `inventory-events` messages from the normal reply stream so an operational error does not block later orders.

The consumer sends a message to this topic when:

- The inventory reply payload is malformed, invalid, or has an unsupported/missing event type.
- The database or another transient operation fails after the configured processing attempts.
- The replay count reaches `Kafka:DeadLetter:MaxReplayCount`.

The DLQ record preserves the original key and payload plus diagnostic fields such as source topic, partition and offset, event type, failure type and reason, processing attempts, replay count, source timestamp, and dead-letter timestamp. Kafka headers include `event-type=DeadLetterMessage`, the original event type, source coordinates, processing attempts, replay count, failure type, and failure reason.

A DLQ record is quarantined, not an automatic retry queue:

1. `OrderService` reads from `inventory-events`.
2. It applies bounded exponential-backoff retries for transient processing failures.
3. Permanent poison or exhausted retries are published to `inventory-events-dlq` and acknowledged by Kafka.
4. Only after DLQ publication succeeds does `OrderService` commit the original source offset.
5. If DLQ publication fails, `OrderService` logs Critical and stops without committing, allowing Kafka to redeliver the original message after restart.

The topic is operationally visible in Kafka UI and can be inspected/replayed only through the Development-only management endpoints. Replay republishes the original payload to `inventory-events`, increments the replay count in Kafka headers, and does not delete the DLQ record. Replaying repeatedly is bounded by `MaxReplayCount` (default `3`). Fix the underlying database/code/configuration issue before replaying.

### Kafka topic provisioning and DLQ administration

On dashboard startup, `ECommerceDashboard` checks all configured topics in `appsettings.json` and creates missing topics with one partition and a replication factor of `1`. This avoids a consumer subscription failing with `Unknown topic or partition` when no producer has created the topic yet.

Development-only endpoints, routed through the API Gateway:

```powershell
# List up to 200 DLQ records
Invoke-RestMethod "http://localhost:5111/api/admin/inventory-events/dlq?limit=50"

# Replay a record identified by its DLQ partition and offset
Invoke-RestMethod -Method Post "http://localhost:5111/api/admin/inventory-events/dlq/0/12/replay"
```

The replay endpoint responds `202 Accepted` for a successful replay, `404 Not Found` when the record is absent, `409 Conflict` when the replay limit has been reached, and `422 Unprocessable Entity` for an invalid DLQ envelope. These endpoints provide no authentication or authorization in the current implementation and must remain disabled outside trusted Development environments.

## Functional scenarios and event flows

| Scenario | API/result | Database effect | Kafka/event-stream effect |
|---|---|---|---|
| Create valid customer | `POST /api/users` → `201 Created` | User and outbox row saved | `UserCreatedEvent` published to `user-events` |
| Duplicate customer email | `POST /api/users` → `409 Conflict` | No new user/outbox row | No event |
| Invalid user/product/order input | Validation response (`400`) | No business record saved | No event |
| Create valid product | `POST /api/inventory` → `201 Created` | Product and outbox row saved | `ProductCreatedEvent` published to `inventory-events` |
| Restock product | `POST /api/inventory/{id}/stock` → `200 OK` | Available stock increases | No event is currently emitted |
| Order with enough stock | `POST /api/orders` → `202 Accepted`, initially Pending | Order/outbox saved; InventoryService decrements stock; reply updates order | `OrderCreatedEvent`, then `StockReservedEvent`; order becomes Confirmed |
| Order exceeds stock | `POST /api/orders` → `202 Accepted`, initially Pending | Order saved; stock unchanged; cancellation reason stored | `OrderCreatedEvent`, then `StockFailedEvent`; order becomes Cancelled |
| Order references missing product | `POST /api/orders` → `202 Accepted`, initially Pending | Order saved; stock unchanged; cancellation reason stored | `OrderCreatedEvent`, then `StockFailedEvent`; order becomes Cancelled |
| Kafka temporarily unavailable after an API write | API can still return success after its database transaction | Business row and pending outbox row remain stored | Outbox worker logs publish errors and retries pending rows; UI event is delayed |
| Database unavailable at write/startup | Request or service startup fails | No successful write | Corresponding outbox event is not published |
| Inventory reply is malformed or has an unsupported event type | Source request already returned; no HTTP response is involved | No order status update | Immediately publish a `DeadLetterMessage` to `inventory-events-dlq`; commit source offset only after Kafka acknowledges DLQ publish |
| Temporary database failure processing inventory reply | Consumer retries with exponential backoff, up to 3 attempts | State is saved only if a retry succeeds | After exhaustion, publish to `inventory-events-dlq`; source offset is committed only after DLQ acknowledgement |
| DLQ publish fails | Consumer logs Critical and stops instead of advancing the source offset | Source message remains uncommitted | Kafka will redeliver the source message when the consumer restarts |
| Operator replays a DLQ record | Development-only POST API republishes original payload to original topic | Normal consumer applies its usual idempotency check | Replay count is bounded; a failed replay is quarantined again |

### End-to-end example: customer, product, and two orders

This example creates a customer, creates a product with **10 units** of stock, places a successful order for **3 units**, then places another order for **8 units**. The second order exceeds the remaining stock. These steps show which service owns each database write and which service consumes each Kafka event.

#### 1. Create a customer

1. The dashboard submits the name and email to `POST /api/users`. The browser request goes through `ApiGateway` to `UserService`.
2. `UserService` validates the request, creates a `UserCreatedEvent`, and saves both the customer and its outbox row in one database save:
   - `UserDb.Users` gets the new customer.
   - `UserDb.OutboxMessages` gets the `UserCreatedEvent` row with `ProcessedOnUtc = NULL` (pending).
3. The API returns `201 Created`. The dashboard refreshes its lists and selects the new customer for the order form.
4. The UserService outbox worker reads the pending row from **UserDb only**, publishes it to Kafka topic `user-events` using the customer ID as key and `event-type=UserCreatedEvent` as a header, then saves `ProcessedOnUtc` after Kafka acknowledges it. The row stays in the table; it is marked processed, not deleted.
5. The dashboard event-stream consumer can display the new event. No `ProcessedEvents` row is created for it: in this application, `UserCreatedEvent` has no service consumer and the dashboard only observes it.

#### 2. Create a product with 10 units

1. The dashboard submits the product name and initial stock to `POST /api/inventory`; the gateway routes it to `InventoryService`.
2. `InventoryService` creates a `Product` and `ProductCreatedEvent`, then saves both together:
   - `InventoryDb.Products` gets the product with `AvailableStock = 10`.
   - `InventoryDb.OutboxMessages` gets a pending `ProductCreatedEvent` row.
3. The API returns `201 Created`. The dashboard refreshes inventory and selects the product for the order form.
4. The InventoryService outbox worker reads this row from **InventoryDb only**, publishes it to `inventory-events` with `event-type=ProductCreatedEvent`, then marks the row processed in InventoryDb after broker acknowledgement.
5. The dashboard can display the event. **Current implementation detail:** OrderService also consumes `inventory-events`, but its reply consumer only handles `StockReservedEvent` and `StockFailedEvent`. It treats `ProductCreatedEvent` as unsupported, publishes a `DeadLetterMessage` to `inventory-events-dlq`, and commits the source offset after that publish succeeds. This DLQ entry does not mean product creation failed; the product was created successfully. It indicates that a non-reply event reached the reply consumer.

#### 3. Place the first order for 3 units (enough stock)

1. The dashboard submits customer ID, product ID, and quantity `3` to `POST /api/orders`. `OrderService` creates an order with status `Pending` and saves:
   - The order in `OrderDb.Orders`.
   - A pending `OrderCreatedEvent` row in `OrderDb.OutboxMessages`.
2. The API returns `202 Accepted` while the order is still pending. The dashboard refreshes its order list; the status may stay Pending until the asynchronous reply arrives.
3. The OrderService outbox worker reads from **OrderDb only**, publishes `OrderCreatedEvent` to `order-events`, then marks that outbox row processed after Kafka acknowledges it.
4. InventoryService consumes `OrderCreatedEvent`. It checks `InventoryDb.ProcessedEvents` using that event's ID. If this is a new ID, it processes the order; if it was already recorded, it skips the duplicate work.
5. Since 3 units are available, InventoryService reduces stock from 10 to **7**. In the same InventoryDb save it:
   - Adds a `ProcessedEvents` row for the consumed `OrderCreatedEvent` ID.
   - Adds a pending `StockReservedEvent` row to `InventoryDb.OutboxMessages`.
6. After the database work succeeds, InventoryService commits the consumed `order-events` offset. Its outbox worker then publishes `StockReservedEvent` to `inventory-events` and marks that outbox row processed after Kafka acknowledges it.
7. OrderService consumes the reply and checks `OrderDb.ProcessedEvents` using the **reply event's** ID. For a new reply, it changes the matching Pending order to **Confirmed** and saves a `ProcessedEvents` row for the `StockReservedEvent` ID in the same OrderDb save. It then commits the consumed `inventory-events` offset.
8. The dashboard refresh/poll shows the confirmed order and stock of 7. Its Kafka event stream can show the `OrderCreatedEvent` and `StockReservedEvent` as they arrive.

#### 4. Place the second order for 8 units (insufficient stock)

1. The dashboard submits another order for the same product, quantity `8`. OrderService saves a new Pending order and a new pending `OrderCreatedEvent` row in `OrderDb`, then returns `202 Accepted`.
2. The OrderService outbox worker publishes that event to `order-events` and marks its row processed after broker acknowledgement.
3. InventoryService consumes the event and checks `InventoryDb.ProcessedEvents`. This is a new event ID, so it processes the order. The product has only 7 units, so stock remains **7**.
4. In one InventoryDb save, it adds a `ProcessedEvents` row for this second `OrderCreatedEvent` ID and a pending `StockFailedEvent` row in `InventoryDb.OutboxMessages`, with reason `Insufficient stock`. It commits the `order-events` offset after the save succeeds.
5. The InventoryService outbox worker publishes `StockFailedEvent` to `inventory-events` and marks its outbox row processed once Kafka acknowledges it.
6. OrderService consumes this reply, checks `OrderDb.ProcessedEvents` using the `StockFailedEvent` ID, changes the still-pending order to **Cancelled**, stores the cancellation reason, and records the reply event ID in `OrderDb.ProcessedEvents`. It then commits the reply offset.
7. The dashboard refresh/poll shows the cancelled order and reason. Inventory remains at 7 units.

#### Database and event record summary

| Database/table | Records created or changed in this example |
|---|---|
| `UserDb.Users` | The new customer |
| `UserDb.OutboxMessages` | `UserCreatedEvent`; later marked processed by setting `ProcessedOnUtc` |
| `UserDb.ProcessedEvents` | This table is not configured in UserDbContext; no service consumes `UserCreatedEvent` |
| `InventoryDb.Products` | The new product; available stock changes from 10 to 7 on the first order and stays at 7 on the second |
| `InventoryDb.OutboxMessages` | `ProductCreatedEvent`, `StockReservedEvent`, `StockFailedEvent`; each is marked processed after Kafka acknowledges its publish |
| `InventoryDb.ProcessedEvents` | One row for each of the two consumed `OrderCreatedEvent` IDs |
| `OrderDb.Orders` | First order becomes Confirmed; second becomes Cancelled with a reason |
| `OrderDb.OutboxMessages` | One `OrderCreatedEvent` row per order; each is marked processed after Kafka acknowledges its publish |
| `OrderDb.ProcessedEvents` | One row for the `StockReservedEvent` ID and one for the `StockFailedEvent` ID |

Each service creates its configured tables when it initializes its database. `OutboxMessages` exists in all three service databases; `ProcessedEvents` exists in InventoryDb and OrderDb, but not UserDb. Rows are created later as requests and consumers run. Outbox rows remain after publishing; `ProcessedOnUtc` records that the relay published them. Consumers save `ProcessedEvents` rows alongside their business update so a redelivery can be recognized. Each worker reads and updates only its own service database; there is no shared worker scanning all three databases.

The dashboard event stream is an observer, not the source of the displayed business state. It starts at the latest Kafka offsets and shows messages received while connected; the UI also refreshes users, products, and orders from the APIs. Because order processing is asynchronous, an order can appear as Pending before its final reply updates the database and dashboard.

### A. Create a customer

```mermaid
sequenceDiagram
	actor User
	participant UI as Dashboard
	participant GW as API Gateway
	participant US as UserService
	participant DB as UserDb + outbox
	participant K as Kafka
	participant Observer as Dashboard event stream

	User->>UI: Submit name and email
	UI->>GW: POST /api/users
	GW->>US: Forward request
	US->>DB: Save user and UserCreatedEvent outbox row
	US-->>UI: 201 Created + user
	DB-->>US: Outbox worker reads pending row
	US->>K: Publish UserCreatedEvent to user-events
	K-->>Observer: New user event
	Observer-->>UI: Display event payload
```

A repeated email is rejected with HTTP 409. Invalid name/email values are rejected with HTTP 400.

### B. Create a product or restock

```mermaid
sequenceDiagram
	actor User
	participant UI as Dashboard
	participant GW as API Gateway
	participant IS as InventoryService
	participant DB as InventoryDb + outbox
	participant K as Kafka
	participant Observer as Dashboard event stream

	User->>UI: Submit product name and opening stock
	UI->>GW: POST /api/inventory
	GW->>IS: Forward request
	IS->>DB: Save product and ProductCreatedEvent outbox row
	IS-->>UI: 201 Created + product
	DB-->>IS: Outbox worker reads pending row
	IS->>K: Publish ProductCreatedEvent to inventory-events
	K-->>Observer: New product event
	Observer-->>UI: Display event payload

	User->>UI: Add stock to existing product
	UI->>GW: POST /api/inventory/{id}/stock
	GW->>IS: Update product stock
	IS->>DB: Save updated stock
	IS-->>UI: 200 OK + updated product
	Note over IS,K: Restocking currently emits no Kafka event
```

Creating a product requires a non-empty name of at most 200 characters and a non-negative initial stock. Restock quantity must be greater than zero. Concurrent stock updates can return HTTP 409 and should be retried after refreshing inventory.

### C. Successful order (sufficient stock)

```mermaid
sequenceDiagram
	actor Customer
	participant UI as Dashboard
	participant GW as API Gateway
	participant OS as OrderService
	participant ODB as OrderDb + outbox
	participant K as Kafka
	participant IS as InventoryService
	participant IDB as InventoryDb + processed events + outbox

	Customer->>UI: Submit user ID, product ID, quantity
	UI->>GW: POST /api/orders
	GW->>OS: Forward request
	OS->>ODB: Save Pending order + OrderCreatedEvent outbox row
	OS-->>UI: 202 Accepted (Pending)
	ODB-->>OS: Outbox worker reads pending row
	OS->>K: Publish OrderCreatedEvent to order-events
	K->>IS: Deliver order event
	IS->>IDB: Check ProcessedEvents; decrement stock; save reply outbox row
	IS->>K: Publish StockReservedEvent to inventory-events
	K->>OS: Deliver inventory reply
	OS->>ODB: Mark event processed; set order Confirmed
	UI->>GW: GET /api/orders/{id} (poll)
	GW->>OS: Forward status lookup
	OS-->>UI: Confirmed
```

The order API validates that IDs are non-empty and quantity is positive; product and user existence are not checked synchronously. Stock availability is decided asynchronously by InventoryService.

### D. Insufficient stock or unknown product

```mermaid
sequenceDiagram
	participant UI as Dashboard
	participant OS as OrderService
	participant K as Kafka
	participant IS as InventoryService
	participant IDB as InventoryDb
	participant ODB as OrderDb

	UI->>OS: POST /api/orders
	OS->>ODB: Save order as Pending and OrderCreatedEvent
	OS->>K: Publish to order-events
	K->>IS: Deliver OrderCreatedEvent
	IS->>IDB: Product missing or stock below quantity
	Note over IS,IDB: Do not decrement stock
	IS->>K: Publish StockFailedEvent to inventory-events
	K->>OS: Deliver StockFailedEvent
	OS->>ODB: Set order Cancelled and save cancellation reason
	UI->>OS: GET /api/orders/{id}
	OS-->>UI: Cancelled + reason
```

The UI receives HTTP 202 when the order is first accepted, not a synchronous stock decision. It should poll the order or watch the dashboard's status panel until the asynchronous result arrives.

### E. Inventory reply poison message and DLQ recovery

```mermaid
sequenceDiagram
    participant K as Kafka inventory-events
    participant C as OrderService consumer
    participant DB as OrderDb
    participant DLQ as Kafka inventory-events-dlq
    participant Admin as Dashboard / Dev replay API

    K->>C: Deliver event at partition P, offset N
    C->>C: Validate event type and payload
    loop Transient error, up to configured attempts
        C->>DB: Apply event
        DB-->>C: Temporary failure
        C->>C: Exponential backoff; do not consume/commit past this message
    end
    C->>DLQ: Publish original payload + source coordinates + failure + attempts
    DLQ-->>C: Broker acknowledges publish
    C->>K: Commit source offset N+1
    Admin->>DLQ: Inspect bounded DLQ records
    Admin->>K: Replay selected original payload to its source topic
    K->>C: Deliver replay with incremented replay-count header
```

Malformed JSON, invalid required fields, and unsupported/missing event types are treated as permanent poison and sent to the DLQ without transient retries. Other processing exceptions receive bounded exponential-backoff retries (defaults: 3 attempts, 500 ms base delay). The consumer processes one message at a time; it does not fetch/commit later messages while retrying the current record. After successful DLQ publication, it commits that source record and continues. If DLQ publication fails, it logs Critical and stops without committing, allowing Kafka redelivery after restart.

The `DeadLetterMessage` value includes source topic/partition/offset, original key, event type and payload, source timestamp, failure type/reason, processing attempts, replay count, and dead-letter timestamp. Kafka headers mirror the key diagnostic fields. OrderService logs each quarantine operation.

Development-only management endpoints are exposed through YARP:

- `GET /api/admin/inventory-events/dlq?limit=50` lists at most 200 stored DLQ messages.
- `POST /api/admin/inventory-events/dlq/{partition}/{offset}/replay` republishes the original key/payload to its original topic, waits for broker acknowledgement, and adds replay metadata. Replay is capped at 3 attempts per DLQ record by default.

The dashboard shows DLQ records and replay controls. Replay does not delete the original DLQ record. Fix the underlying cause before replaying. Since replay republishes to the end of the source topic, it may be processed after newer records and cannot restore historical ordering; use it only when that ordering consequence is acceptable. Keep the replay endpoints restricted to trusted Development environments; they have no production authentication/authorization layer.

## Reliability and current boundaries

- Business state and corresponding outbox rows are persisted together for customer creation, product creation, and order creation. A later Kafka outage leaves pending rows available for publisher retries.
- Consumers use `ProcessedEvents` to recognize duplicate integration events. This supports idempotent processing, but Kafka/outbox delivery should still be treated as **at least once**, not as a global exactly-once guarantee.
- Product stock is decremented only when InventoryService finds the product and has sufficient stock.
- Restocking currently updates the database only; it does not produce an inventory event.
- UserCreated/ProductCreated events describe creation; no customer-update, product-update, or restock event is currently defined.
- `EnsureCreated` is used for local startup convenience. It is not a schema migration strategy; use EF Core migrations when evolving deployed schemas.
- The dashboard event stream starts at Kafka's latest offsets. It will not replay events produced before the dashboard connected; the DLQ management list is a separate bounded read from the beginning of its topic.
- Health routes are liveness endpoints; they do not check SQL Server or Kafka readiness.
- The gateway's YARP destinations and dashboard CORS origin are configured for local HTTP ports. Update configuration when hosting services in containers or at other addresses.

## Build

From the repository root:

```powershell
dotnet build .\ECommerce.slnx
```

## Repository layout

```text
.
├── ApiGateway/          YARP routes and gateway health endpoint
├── ECommerceDashboard/  Browser dashboard and Kafka SSE observer
├── InventoryService/   Product API, stock logic, and OrderCreated consumer
├── OrderService/       Order API and inventory reply consumer
├── Shared.Contracts/    Integration events and generic outbox publisher
├── UserService/        Customer API and outbox-backed event producer
├── docker-compose.yml  Kafka in KRaft mode and Kafka UI
└── ECommerce.slnx      Solution project list
```
