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

The dashed database-to-Kafka paths represent each service's **outbox worker**: business data and an outbox message are saved in the same database operation; a background worker later publishes pending messages to Kafka. Kafka delivery is asynchronous, so an API response can precede the corresponding event appearing in the dashboard.

## Projects and responsibilities

| Project | Responsibility | Main persisted data / behavior |
|---|---|---|
| `ApiGateway` | YARP reverse proxy and dashboard CORS policy | Routes `/api/users/**`, `/api/orders/**`, `/api/inventory/**` to their API services; `GET /health` |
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
| `inventory-events` | InventoryService outbox worker | OrderService, dashboard observer | `ProductCreatedEvent`, `StockReservedEvent`, `StockFailedEvent` |

Outbox messages use the entity/order ID as their Kafka key and include an `event-type` Kafka header. The dashboard displays topic, event type, payload, partition, and offset for messages received during its current session.

The dashboard consumer uses a unique group ID, starts at the latest offsets, and does not commit offsets. It is an observer and does not compete with the service consumers. To inspect earlier records, use Kafka UI at <http://localhost:8080>.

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

## Reliability and current boundaries

- Business state and corresponding outbox rows are persisted together for customer creation, product creation, and order creation. A later Kafka outage leaves pending rows available for publisher retries.
- Consumers use `ProcessedEvents` to recognize duplicate integration events. This supports idempotent processing, but Kafka/outbox delivery should still be treated as **at least once**, not as a global exactly-once guarantee.
- Product stock is decremented only when InventoryService finds the product and has sufficient stock.
- Restocking currently updates the database only; it does not produce an inventory event.
- UserCreated/ProductCreated events describe creation; no customer-update, product-update, or restock event is currently defined.
- `EnsureCreated` is used for local startup convenience. It is not a schema migration strategy; use EF Core migrations when evolving deployed schemas.
- The dashboard event stream starts at Kafka's latest offsets. It will not replay events produced before the dashboard connected.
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
├── ECommerceDashboard/  Browser dashboard, Kafka SSE observer, and project README
├── InventoryService/   Product API, stock logic, and OrderCreated consumer
├── OrderService/       Order API and inventory reply consumer
├── Shared.Contracts/    Integration events and generic outbox publisher
├── UserService/        Customer API and outbox-backed event producer
├── docker-compose.yml  Kafka in KRaft mode and Kafka UI
└── ECommerce.slnx      Solution project list
```
