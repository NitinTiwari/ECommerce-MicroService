# E-Commerce Microservices

A local-development e-commerce sample demonstrating separate .NET APIs, SQL persistence, asynchronous order processing with Kafka, an API gateway, and a live dashboard for exercising and observing the system.

## At a glance

- **UserService** handles customer identities and publishes `UserCreatedEvent`.
- **InventoryService** owns product prices/stock and reserves or releases stock for orders.
- **OrderService** starts the order saga; stock and wallet payment outcomes update its order status asynchronously.
- **Payment** owns wallet balances, payment methods, payment records, refunds, and the wallet ledger in its own PaymentDb.
- **ApiGateway** uses YARP to route authenticated HTTP traffic to the services.
- **ECommerceDashboard** provides product/order/wallet views and a live Kafka event stream.
- **Kafka** runs in KRaft mode with Kafka UI using Docker Compose.
- Each business API uses its own SQL Server LocalDB database and Windows Integrated Security in the checked-in local settings.

## Architecture

```mermaid
flowchart LR
	Browser[Browser]
	Dashboard[ECommerceDashboard<br/>localhost:5112]
	Gateway[ApiGateway · YARP<br/>localhost:5111]
	User[UserService<br/>localhost:5276]
	Inventory[InventoryService<br/>localhost:5278]
	Order[OrderService<br/>localhost:5275]
	Payment[Payment<br/>localhost:5279]
	UserDb[(UserDb<br/>SQL Server LocalDB)]
	InventoryDb[(InventoryDb<br/>SQL Server LocalDB)]
	OrderDb[(OrderDb<br/>SQL Server LocalDB)]
	PaymentDb[(PaymentDb<br/>SQL Server LocalDB)]
	Kafka[(Apache Kafka<br/>KRaft · localhost:9092)]
	KafkaUi[Kafka UI<br/>localhost:8080]

	Browser --> Dashboard
	Dashboard -->|REST requests| Gateway
	Gateway -->|/api/users| User
	Gateway -->|/api/inventory| Inventory
	Gateway -->|/api/orders| Order
	Gateway -->|/api/payments, /api/wallet| Payment
	User --> UserDb
	Inventory --> InventoryDb
	Order --> OrderDb
	Payment --> PaymentDb
	UserDb -. outbox publisher .-> Kafka
	OrderDb -. outbox publisher .-> Kafka
	InventoryDb -. outbox publisher .-> Kafka
	PaymentDb -. outbox publisher .-> Kafka
	Kafka -->|order-events| Inventory
	Kafka -->|inventory-events| Order
	Kafka -->|payment-requests| Payment
	Kafka -->|payment-events| Order
	Kafka -->|inventory-commands| Inventory
	Dashboard -. read-only SSE consumer .-> Kafka
	KafkaUi -. inspect topics/messages .-> Kafka
```

The dashed database-to-Kafka paths represent each service's **outbox relay**. The relay is not a separate service: each API hosts the shared `OutboxPublisherWorker<TDbContext>` as a background worker. It polls that service's database for pending outbox rows and publishes them to Kafka. Kafka delivery is asynchronous, so an API response can precede the corresponding event appearing in the dashboard.

## Architecture and design patterns

| Pattern | How this solution uses it |
|---|---|
| **Microservices architecture** | UserService, InventoryService, OrderService, and Payment are separately hosted APIs with service-owned databases. |
| **API Gateway** | YARP exposes one authenticated HTTP entry point and routes user, inventory, order, wallet, and payment paths to their owners. |
| **Rate limiting** | ASP.NET Core applies an in-memory token bucket per client IP at the gateway, protecting all proxied API routes with a bounded burst and HTTP 429 responses when the allowance is exhausted. |
| **Event-driven architecture** | Services exchange integration events asynchronously through Kafka topics instead of making synchronous service-to-service calls for order processing. |
| **Transactional Outbox** | Each service saves a business change and its outgoing event record in the same local database transaction. Its hosted outbox relay later publishes pending records to Kafka; SQL Server and Kafka are not coordinated with two-phase commit. |
| **Idempotent Consumer** | InventoryService and OrderService record processed event IDs in `ProcessedEvents` to recognize duplicate deliveries and avoid repeating event effects. Delivery is still at least once, not globally exactly once. |
| **Choreography-based Saga** | OrderService requests stock; a reservation starts a wallet debit; payment success confirms the order, while payment failure cancels it and triggers stock release. Refund events update the order. No central orchestrator or distributed 2PC is used. |
| **Dependency Injection** | ASP.NET Core DI supplies DbContexts, Kafka producers, and hosted background consumers/publishers to endpoints and services. |

### Outbox relay and transaction boundaries

Each of `UserService`, `InventoryService`, `OrderService`, and `Payment` registers the shared `OutboxPublisherWorker<TDbContext>` as a hosted background service. The worker runs inside its service process and uses that service's database context and Kafka producer. Each service database has its own `OutboxMessages` table; there is no central worker querying them all. The generic `TDbContext` type in each registration determines which database that worker reads:

| Service registration | Database table read by that worker |
|---|---|
| `OutboxPublisherWorker<UserDbContext>` | `UserDb.OutboxMessages` |
| `OutboxPublisherWorker<InventoryDbContext>` | `InventoryDb.OutboxMessages` |
| `OutboxPublisherWorker<OrderDbContext>` | `OrderDb.OutboxMessages` |
| `OutboxPublisherWorker<PaymentDbContext>` | `PaymentDb.OutboxMessages` |

Each service's database connection string configures its DbContext. The worker resolves that context from dependency injection, so it only queries its own database and updates those same outbox rows after publishing.

### How `OutboxPublisherWorker` works

1. An API handler saves the business change and its `OutboxMessage` row together in one database save. The row contains the Kafka topic, message key, event type, payload, and creation time. `ProcessedOnUtc` is initially empty, meaning the event still needs publishing.
2. Every service's worker wakes about once per second, creates a database scope, resolves its own DbContext, and selects up to 20 unprocessed rows from that context's `OutboxMessages` table in creation-time order.
3. For each row, it publishes the payload to the row's Kafka topic, using the row's key and adding the event type as a Kafka header. It waits for Kafka's producer result before proceeding.
4. After Kafka confirms a publish, the worker sets `ProcessedOnUtc` and clears the row's previous error value. Once the selected rows have all been published, it saves those status changes to the database.
5. If an operation throws, the worker logs the error and tries again on its next polling cycle. Rows whose completion marker was not saved remain eligible to be published again.

This implementation does **not** use a separate relay microservice or distributed two-phase commit (2PC). The business update and event intent are saved atomically in the service's SQL database; Kafka publication happens afterward. This prevents losing the event intent when Kafka is unavailable, but it does not make the database write and Kafka publish one distributed transaction. An API may succeed before its event reaches Kafka.

Delivery is **at least once**, not exactly once. The worker saves completion markers after publishing a batch. If Kafka accepted a message but a later publish in that batch fails, or the service stops before the marker is saved, a previously published message may be sent again. Consumers should therefore be idempotent; InventoryService, OrderService, and Payment use processed-event tracking for that purpose. This can prevent duplicate business effects, but is not a cross-database/Kafka atomic transaction.

**Patterns not currently implemented:** endpoints use EF Core DbContexts directly rather than a dedicated Repository layer. The codebase is not structured as full CQRS with separate read/write models or pipelines; it has distinct endpoints but shares the same persistence model.

## Projects and responsibilities

| Project | Responsibility | Main persisted data / behavior |
|---|---|---|
| `ApiGateway` | YARP reverse proxy, dashboard CORS policy, JWT validation, and rate limiting | Routes user, order, inventory, wallet, and payment APIs to their owners; `GET /health` |
| `UserService` | Customer API and `UserCreatedEvent` producer | `Users`, `OutboxMessages` |
| `InventoryService` | Product and stock API; order-event consumer; inventory-event producer | `Products`, `OutboxMessages`, `ProcessedEvents` |
| `OrderService` | Authenticated customer-owned order API; inventory/payment saga consumers | `Orders` with payment snapshot, `OutboxMessages`, `ProcessedEvents` |
| `Payment` | Authenticated wallet/payment/refund API, payment-request consumer, payment-event producer | `WalletAccounts`, `PaymentMethods`, `Payments`, `Refunds`, `WalletLedgerEntries`, `OutboxMessages`, `ProcessedEvents` in PaymentDb |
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
| Dashboard | <http://localhost:5112> | Sign in, create priced products, manage demo wallet funds, place orders, request refunds, view status/events |
| API Gateway | <http://localhost:5111> | Public local API entry point |
| UserService | <http://localhost:5276> | Direct service endpoint |
| OrderService | <http://localhost:5275> | Direct service endpoint; validates JWT |
| InventoryService | <http://localhost:5278> | Direct service endpoint |
| Payment | <http://localhost:5279> | Direct service endpoint; validates JWT |
| Kafka UI | <http://localhost:8080> | Browse Kafka cluster, topics, and messages |
| Kafka external listener | `localhost:9092` | Used by locally running .NET services and dashboard |

Each API service and the gateway has a `GET /health` route. API services expose OpenAPI JSON at `/openapi/v1.json` in Development.

## API gateway rate limiting

The API Gateway uses ASP.NET Core's built-in token-bucket rate limiter for requests routed through YARP. Each client IP address gets a bucket with capacity for 60 requests; 60 tokens are replenished every minute. This allows short bursts while limiting sustained traffic. Requests are not queued: once the bucket is empty, the gateway returns `429 Too Many Requests`, a JSON message, and a `Retry-After` header. The gateway `/health` endpoint is excluded so health probes continue to work during traffic spikes.

The limit applies to all routes through the gateway, including user, order, inventory, wallet, payment, and DLQ admin APIs. Calls made directly to the individual service ports bypass gateway rate limiting; use the gateway as the client-facing entry point. The current limiter is in-memory and per gateway process, so multiple gateway replicas each maintain separate limits. For a distributed or production deployment, enforce a shared limit at the edge/API management layer or use a distributed rate-limiting store, and configure trusted forwarded headers before partitioning on client IP behind a proxy.

## Customer sign-up and JWT authentication

The dashboard opens at `/signin.html`. A customer can create an account with their name, email, and a password of at least 8 characters, or sign in with email and password. Passwords are stored as salted password hashes using ASP.NET Core's `PasswordHasher`; the plaintext password is not stored. Sign-up creates a `User` and `UserCreatedEvent` outbox row together. Existing passwordless customer rows can be upgraded with a password through sign-up; this updates the existing account instead of creating a second user or a second creation event. Email ownership is not verified, so this is suitable for the local demo, not production identity proofing.

On sign-up or sign-in, `UserService` issues a one-hour JWT signed with HMAC-SHA256. The browser keeps it in `sessionStorage` for the current tab session and sends it as a bearer token. The API Gateway validates the signature, issuer, audience, and expiry for user, order, inventory, wallet, payment, and DLQ API routes. The dashboard also validates the token on its Kafka event-stream endpoint. OrderService and Payment independently validate the bearer token and use its `sub` claim to scope order, wallet, payment, and refund operations to that customer. Sign-out removes the browser token; an expired or rejected token returns the user to the sign-in page. The sign-up and sign-in endpoints and health checks are public.

Configure the same private signing key in UserService, ApiGateway, ECommerceDashboard, OrderService, and Payment using .NET user-secrets. From the `Ecommerce` folder, generate one key and set it for all five projects in PowerShell:

```powershell
$jwtKey = [Convert]::ToBase64String([System.Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
dotnet user-secrets set "Jwt:SigningKey" $jwtKey --project .\UserService\UserService.csproj
dotnet user-secrets set "Jwt:SigningKey" $jwtKey --project .\ApiGateway\ApiGateway.csproj
dotnet user-secrets set "Jwt:SigningKey" $jwtKey --project .\ECommerceDashboard\ECommerceDashboard.csproj
dotnet user-secrets set "Jwt:SigningKey" $jwtKey --project .\OrderService\OrderService.csproj
dotnet user-secrets set "Jwt:SigningKey" $jwtKey --project .\Payment\Payment.csproj
```

Restart these projects after setting the secret. Never commit the signing key. UserService adds a nullable `PasswordHash` column to an existing `UserDb.Users` table at startup, because `EnsureCreated` does not update an already-created schema. InventoryService and OrderService similarly add `Products.UnitPrice` and the order payment/refund snapshot columns to existing local databases. New deployed environments should use EF Core migrations rather than these local-demo startup checks. For a production deployment, use HTTPS, a managed secret store, email verification, stronger account protections, and a proper database migration process; browser-held bearer tokens are accessible to JavaScript running on the dashboard origin.

## Run locally

### Prerequisites

- Windows with .NET 11 SDK and Visual Studio 2026 (or the .NET CLI)
- Docker Desktop running with Linux containers enabled
- SQL Server LocalDB installed (`sqllocaldb info MSSQLLocalDB` should list the instance)

### 1. Start Kafka and Kafka UI

From the `Ecommerce` folder:

```powershell
docker compose up -d
docker compose ps
```

Kafka is available to local processes at `localhost:9092`; Kafka UI is at <http://localhost:8080>. Compose stores Kafka data in the `kafka_data` named volume.

### 2. Start the APIs and gateway

In Visual Studio, configure `UserService`, `InventoryService`, `OrderService`, `Payment`, and `ApiGateway` as multiple startup projects and start them with **F5**. Alternatively, start each project in its own terminal using its `http` launch profile:

```powershell
dotnet run --project .\UserService\UserService.csproj --launch-profile http
dotnet run --project .\InventoryService\InventoryService.csproj --launch-profile http
dotnet run --project .\OrderService\OrderService.csproj --launch-profile http
dotnet run --project .\Payment\Payment.csproj --launch-profile http
dotnet run --project .\ApiGateway\ApiGateway.csproj --launch-profile http
```

The business APIs use Windows Integrated Security and create their local databases/tables at startup via EF Core `EnsureCreated`. Payment creates the separate `PaymentDb`; startup also adds the new price/payment columns to existing InventoryDb and OrderDb tables. The Windows account running the services must be allowed to connect to LocalDB. The current connection strings target `(localdb)\MSSQLLocalDB`; update each service's `ConnectionStrings:DefaultConnection` if you use a different local SQL Server instance.

Payment's schema can also be created manually with `Payment\Database\PaymentDb.sql` (run it from SQL Server Management Studio or `sqlcmd`). It is safe to rerun: existing tables and indexes are left in place. The script creates the wallet, payment, refund, ledger, outbox, and processed-event tables and the unique indexes used for idempotency. It does not insert customer or wallet data. Run it against a fresh database before starting Payment; EF Core `EnsureCreated` does not apply schema changes to a database that already contains tables.

### 3. Start the dashboard

Start the `ECommerceDashboard` project with its `http` profile, or run:

```powershell
dotnet run --project .\ECommerceDashboard\ECommerceDashboard.csproj --launch-profile http
```

Open <http://localhost:5112>. The dashboard sends browser API requests to the gateway at `http://localhost:5111`; the gateway allows the dashboard's local origin. The dashboard's Kafka consumer runs in the dashboard process and connects to `localhost:9092`.

The dashboard lets customers sign in, create priced products, add development wallet funds, place orders, request refunds, and follow asynchronous order/payment status. Its event stream displays messages received after it connects, including topic, event type, key, payload, partition, and offset. It is an observer with a unique consumer group, starts at Kafka's latest offsets, and does not commit offsets; use Kafka UI at <http://localhost:8080> to inspect older messages. The dashboard also lists `inventory-events-dlq` records and provides Development-only replay controls; see [DLQ recovery](#e-inventory-reply-poison-message-and-dlq-recovery) for behavior and cautions.

### 4. Check service health

```powershell
Invoke-RestMethod http://localhost:5111/health
Invoke-RestMethod http://localhost:5276/health
Invoke-RestMethod http://localhost:5275/health
Invoke-RestMethod http://localhost:5278/health
Invoke-RestMethod http://localhost:5279/health
Invoke-RestMethod http://localhost:5112/health
```

Each responds with `{"status":"healthy"}` when that process is running. This is a process liveness check; it does not prove that downstream dependencies are healthy.

## API reference

Application APIs are exposed through the gateway at `http://localhost:5111`. OrderService and Payment also validate JWTs directly; UserService and InventoryService are intended to be reached through the gateway and their direct local ports must not be exposed to untrusted clients.

| Method | Route | Behavior |
|---|---|---|
| `POST` | `/api/auth/signup` | Create or upgrade a customer account and return a JWT |
| `POST` | `/api/auth/login` | Verify email/password and return a JWT |
| `GET` | `/api/users` | List users; requires a valid gateway bearer token |
| `GET` | `/api/users/{id}` | Get one user; requires a valid gateway bearer token |
| `POST` | `/api/users` | Create user; requires a valid gateway bearer token and saves a `UserCreatedEvent` outbox row |
| `GET` | `/api/inventory` | List products and current stock; requires a valid gateway bearer token |
| `GET` | `/api/inventory/{id}` | Get one product; requires a valid gateway bearer token |
| `POST` | `/api/inventory` | Create a priced product and initial stock; saves a `ProductCreatedEvent` outbox row |
| `PUT` | `/api/inventory/{id}/price` | Update a product's future checkout price |
| `POST` | `/api/inventory/{id}/stock` | Add stock to a product; currently does not emit a Kafka event |
| `GET` | `/api/orders` | List only the authenticated customer's orders |
| `GET` | `/api/orders/{id}` | Get an owned order and current stock/payment/refund status |
| `POST` | `/api/orders` | Start an order for the authenticated customer; saves its `OrderCreatedEvent` outbox row |
| `GET` | `/api/wallet` | Get the authenticated customer's wallet and recent ledger entries |
| `POST` | `/api/wallet/top-up` | Development only: idempotently credit simulated wallet funds |
| `GET` | `/api/payments/methods` | Get the customer's saved wallet method |
| `GET` | `/api/payments` | List the customer's recent payment records |
| `GET` | `/api/payments/{id}` | Get an owned payment and its refunds |
| `POST` | `/api/payments/{id}/refund` | Apply an idempotent partial/full refund back to the wallet |

### Example: sign in, fund a wallet, and place a paid order

```powershell
$base = 'http://localhost:5111'
$suffix = [guid]::NewGuid().ToString('N')
$auth = Invoke-RestMethod -Method Post -Uri "$base/api/auth/signup" -ContentType 'application/json' -Body (@{
  fullName = 'Sample Customer'
  email = "sample-$suffix@example.test"
  password = 'LocalDemoPassword1!'
} | ConvertTo-Json)
$headers = @{ Authorization = "Bearer $($auth.accessToken)" }

$product = Invoke-RestMethod -Method Post -Uri "$base/api/inventory" -Headers $headers -ContentType 'application/json' -Body (@{
  name = 'Sample Product'
  unitPrice = 25.00
  initialStock = 5
} | ConvertTo-Json)

$wallet = Invoke-RestMethod -Uri "$base/api/wallet" -Headers $headers
Invoke-RestMethod -Method Post -Uri "$base/api/wallet/top-up" -Headers ($headers + @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() }) -ContentType 'application/json' -Body (@{ amount = 100.00 } | ConvertTo-Json)
$method = (Invoke-RestMethod -Uri "$base/api/payments/methods" -Headers $headers)[0]
$order = Invoke-RestMethod -Method Post -Uri "$base/api/orders" -Headers $headers -ContentType 'application/json' -Body (@{
  productId = $product.id
  quantity = 2
  paymentMethodId = $method.id
} | ConvertTo-Json)

# Order creation returns immediately; poll until stock and wallet payment finish.
Start-Sleep -Seconds 5
Invoke-RestMethod -Uri "$base/api/orders/$($order.id)" -Headers $headers
Invoke-RestMethod -Uri "$base/api/wallet" -Headers $headers
```

A successful order eventually becomes `Confirmed` after the wallet is debited; available stock decreases by the ordered quantity. The sample sign-up password is only for local testing. Demo top-up is available only in Development.

## Kafka topics and events

| Topic | Producer | Consumer(s) | Event types |
|---|---|---|---|
| `user-events` | UserService outbox worker | Dashboard observer | `UserCreatedEvent` |
| `order-events` | OrderService outbox worker | InventoryService, dashboard observer | `OrderCreatedEvent` |
| `inventory-events` | InventoryService outbox worker | OrderService reply consumer, dashboard observer | `ProductCreatedEvent`, `StockReservedEvent`, `StockFailedEvent`, `StockReleasedEvent` |
| `payment-requests` | OrderService outbox worker | Payment payment-request consumer | `PaymentRequestedEvent` |
| `payment-events` | Payment outbox worker | OrderService payment-event consumer, dashboard observer | `PaymentSucceededEvent`, `PaymentFailedEvent`, `PaymentRefundedEvent` |
| `inventory-commands` | OrderService outbox worker | Inventory stock-release consumer | `StockReleaseRequestedEvent` |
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
| Order with enough stock and wallet funds | `POST /api/orders` → `202 Accepted`, initially Pending | Inventory reserves stock; PaymentDb debits wallet and records payment; OrderDb becomes Confirmed | `OrderCreatedEvent` → `StockReservedEvent` → `PaymentRequestedEvent` → `PaymentSucceededEvent` |
| Order exceeds stock | `POST /api/orders` → `202 Accepted`, initially Pending | Stock unchanged; order becomes Cancelled | `OrderCreatedEvent`, then `StockFailedEvent`; no payment request |
| Payment lacks wallet funds | `POST /api/orders` → `202 Accepted`; initially Pending | PaymentDb records failure; InventoryDb restores reservation; order becomes PaymentFailed | `PaymentFailedEvent` → `StockReleaseRequestedEvent` → `StockReleasedEvent` |
| Full/partial refund | `POST /api/payments/{id}/refund` | PaymentDb credits wallet, records refund/ledger and updates payment; OrderDb tracks refund status | `PaymentRefundedEvent` updates order status |
| Order references missing product | `POST /api/orders` → `202 Accepted`, initially Pending | Order saved; stock unchanged; cancellation reason stored | `OrderCreatedEvent`, then `StockFailedEvent`; order becomes Cancelled |
| Kafka temporarily unavailable after an API write | API can still return success after its database transaction | Business row and pending outbox row remain stored | Outbox worker logs publish errors and retries pending rows; UI event is delayed |
| Database unavailable at write/startup | Request or service startup fails | No successful write | Corresponding outbox event is not published |
| Inventory reply is malformed or has an unsupported event type | Source request already returned; no HTTP response is involved | No order status update | Immediately publish a `DeadLetterMessage` to `inventory-events-dlq`; commit source offset only after Kafka acknowledges DLQ publish |
| Temporary database failure processing inventory reply | Consumer retries with exponential backoff, up to 3 attempts | State is saved only if a retry succeeds | After exhaustion, publish to `inventory-events-dlq`; source offset is committed only after DLQ acknowledgement |
| DLQ publish fails | Consumer logs Critical and stops instead of advancing the source offset | Source message remains uncommitted | Kafka will redeliver the source message when the consumer restarts |
| Operator replays a DLQ record | Development-only POST API republishes original payload to original topic | Normal consumer applies its usual idempotency check | Replay count is bounded; a failed replay is quarantined again |

### End-to-end example: customer, wallet, orders, and refund

This example starts with a signed-in customer, credits **$100** of development wallet funds, creates a product priced at **$25** with **10 units** in stock, and places orders to demonstrate a successful wallet debit, insufficient stock, insufficient wallet funds with stock compensation, and a refund.

#### 1. Sign in as a customer

1. The customer signs up or signs in through `/signin.html`; `UserService` validates credentials and issues a JWT whose `sub` claim is the customer ID.
2. Customer identity remains in `UserDb.Users`. Wallet balances and payment history do not go into that table: `PaymentService` owns them in `PaymentDb`, keyed by the same customer ID without a cross-database foreign key.
3. The dashboard sends the JWT on wallet/order requests. OrderService and Payment independently validate it and derive the owner ID from `sub`; the browser cannot choose another customer's ID.
4. The UserService outbox worker reads the pending row from **UserDb only**, publishes it to Kafka topic `user-events` using the customer ID as key and `event-type=UserCreatedEvent` as a header, then saves `ProcessedOnUtc` after Kafka acknowledges it. The row stays in the table; it is marked processed, not deleted.
5. The dashboard event-stream consumer can display the new event. No `ProcessedEvents` row is created for it: in this application, `UserCreatedEvent` has no service consumer and the dashboard only observes it.

#### 2. Create the product and fund the wallet

1. The dashboard creates a product with name, unit price `$25.00`, and initial stock `10`. InventoryService saves the price and stock in `InventoryDb.Products`, with a `ProductCreatedEvent` outbox row in the same write.
2. InventoryService's outbox worker publishes `ProductCreatedEvent` to `inventory-events`. OrderService's reply consumer recognizes only stock replies; the dashboard observer sees product creation, while OrderService quarantines this unrelated event in the existing inventory DLQ (it does not undo product creation).
3. The dashboard requests `GET /api/wallet`; PaymentService creates the customer's zero-balance `WalletAccount` and saved `Wallet` `PaymentMethod` in PaymentDb if needed.
4. In Development, `POST /api/wallet/top-up` with `$100` and an `Idempotency-Key` credits the wallet and writes a `Credit` ledger row. This is a local simulation, not a real deposit or card transaction.

#### 3. Place a successful order for 3 units

1. The dashboard posts product ID, quantity `3`, and the saved wallet method ID to `POST /api/orders`. It does not send a user ID or amount; OrderService reads the customer from the JWT, creates a `Pending` order, and saves an `OrderCreatedEvent` outbox row atomically.
2. InventoryService consumes `OrderCreatedEvent`, checks `ProcessedEvents`, verifies price/stock, decrements stock from `10` to `7`, and saves a `StockReservedEvent` containing the catalog's `$25.00` unit price.
3. OrderService consumes the reservation and in one OrderDb save records the amount `$75.00`, changes status to `PaymentPending`, records the event ID, and stores a `PaymentRequestedEvent` outbox row.
4. PaymentService consumes the request, checks its own `ProcessedEvents`, and in a serializable PaymentDb transaction debits the wallet from `$100` to `$25`, records a `Succeeded` payment and `Debit` ledger entry, and saves `PaymentSucceededEvent` in its outbox. The consumed request is recorded in `PaymentDb.ProcessedEvents` in that same transaction.
5. OrderService consumes `PaymentSucceededEvent`, stores the payment ID/status, changes the order to `Confirmed`, records the event ID, and commits the Kafka offset. The dashboard eventually shows Confirmed, total `$75`, stock `7`, and wallet `$25`.

#### 4. The next order exceeds stock

1. The customer places an order for quantity `8`. OrderService again stores the order and `OrderCreatedEvent` in OrderDb and returns `202 Accepted`.
2. InventoryService has only `7` units. It leaves stock unchanged and saves `StockFailedEvent` with `Insufficient stock`; no payment request/payment row is created and the wallet remains `$25`.
3. OrderService changes the order to `Cancelled` and records the reason. The dashboard shows the asynchronous cancellation.

#### 5. Payment declines and stock is compensated

1. With stock still `7`, the customer orders `2` units (`$50` total), but the wallet has only `$25`.
2. InventoryService reserves two units (stock `7` to `5`) and publishes `StockReservedEvent`; OrderService queues the `$50` payment request.
3. PaymentService writes a `Failed` payment with reason `Insufficient wallet balance`; it does not add a debit ledger entry or change the `$25` wallet balance. It publishes `PaymentFailedEvent`.
4. OrderService marks the order `PaymentFailed` and stores a `StockReleaseRequestedEvent` in its outbox. InventoryService consumes it once, restores stock from `5` to `7`, records its event ID, and publishes `StockReleasedEvent`.

#### 6. Refund the successful payment

1. The customer sends a full or partial amount plus an idempotency key to `POST /api/payments/{paymentId}/refund`.
2. PaymentService checks ownership and remaining refundable amount, then atomically writes a `Refunds` row, credits the wallet, adds a `Refund` ledger entry, updates the payment status/refunded total, and writes `PaymentRefundedEvent` to its outbox.
3. OrderService consumes the event and updates the order to `PartiallyRefunded` or `Refunded`. A refund changes wallet/payment records; it does not automatically restock inventory.

#### Database and event record summary

| Database/table | Records created or changed in this example |
|---|---|
| `UserDb.Users` | The new customer |
| `UserDb.OutboxMessages` | `UserCreatedEvent`; later marked processed by setting `ProcessedOnUtc` |
| `UserDb.ProcessedEvents` | This table is not configured in UserDbContext; no service consumes `UserCreatedEvent` |
| `InventoryDb.Products` | The `$25` product; available stock ends at 7 after payment failure compensation |
| `InventoryDb.OutboxMessages` | `ProductCreatedEvent`, `StockReservedEvent`, `StockFailedEvent`, `StockReleasedEvent`; each is marked processed after Kafka acknowledges its publish |
| `InventoryDb.ProcessedEvents` | Consumed order requests and stock-release command IDs prevent duplicate stock changes |
| `OrderDb.Orders` | Paid order becomes Refunded; stock-exceeded order is Cancelled; low-wallet order is PaymentFailed; payment/refund totals are stored |
| `OrderDb.OutboxMessages` | Order creation, payment request, and stock compensation events; marked processed after Kafka acknowledgement |
| `OrderDb.ProcessedEvents` | Rows for consumed inventory and payment event IDs |
| `PaymentDb.WalletAccounts` | Balance ends at `$100`: `$100` development credit, `$75` debit, and `$75` refund |
| `PaymentDb.PaymentMethods` | Non-sensitive wallet method reference; no card number/CVV is stored |
| `PaymentDb.Payments` | One payment attempt per order, status, amount, and refunded total |
| `PaymentDb.WalletLedgerEntries` | Immutable credit/debit/refund entries with idempotency keys and resulting balances |
| `PaymentDb.Refunds` | Each partial/full refund, tied to payment and idempotency key |
| `PaymentDb.OutboxMessages` | Payment success/failure/refund events; marked processed after Kafka acknowledgement |
| `PaymentDb.ProcessedEvents` | Payment request IDs already applied to avoid duplicate wallet debits |

Each service creates its configured tables when it initializes its database. PaymentService owns PaymentDb; it does not add wallet columns to UserDb or share tables with OrderService. Outbox rows remain after publishing and `ProcessedOnUtc` records relay completion. Each consumer stores processed IDs alongside the business update so redeliveries do not repeat debits, refunds, or stock changes. Each worker reads only its own service database; there is no shared worker scanning databases.

The dashboard event stream is an observer, not the source of the displayed business state. It starts at the latest Kafka offsets and shows messages received while connected; the UI also refreshes users, products, orders, wallet balance, and payment methods from their owning APIs. Because order processing is asynchronous, an order can appear as Pending before its final reply updates the database and dashboard.

### A. Sign up or sign in

```mermaid
sequenceDiagram
	actor Customer
	participant UI as Sign-in page
	participant GW as API Gateway
	participant US as UserService
	participant DB as UserDb + outbox
	participant K as Kafka

	Customer->>UI: Submit name, email, password
	UI->>GW: POST /api/auth/signup
	GW->>US: Forward signup request
	US->>DB: Save password hash and user
	US->>DB: Save UserCreatedEvent outbox row for a new account
	US-->>UI: JWT and customer identity
	DB-->>US: Outbox worker publishes event
	US->>K: UserCreatedEvent to user-events
	UI->>UI: Store JWT for this browser session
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

	User->>UI: Submit product name, unit price, and opening stock
	UI->>GW: POST /api/inventory
	GW->>IS: Forward request
	IS->>DB: Save priced product and ProductCreatedEvent outbox row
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

Creating a product requires a non-empty name of at most 200 characters, a price greater than zero with at most two decimals, and a non-negative initial stock. Existing products upgraded from the old schema receive a `$0.00` placeholder and cannot be ordered until their price is updated with `PUT /api/inventory/{id}/price`. Restock quantity must be greater than zero. Concurrent stock updates can return HTTP 409 and should be retried after refreshing inventory.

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
	participant Pay as PaymentService
	participant PDB as PaymentDb + wallet ledger

	Customer->>UI: Submit product, quantity, wallet method
	UI->>GW: POST /api/orders + JWT
	GW->>OS: Forward request and bearer token
	OS->>ODB: Save Pending order + OrderCreatedEvent outbox row
	OS-->>UI: 202 Accepted (Pending)
	OS->>K: Publish OrderCreatedEvent
	K->>IS: Reserve stock and snapshot catalog price
	IS->>K: Publish StockReservedEvent
	K->>OS: Reservation reply
	OS->>ODB: Set PaymentPending + PaymentRequestedEvent outbox
	OS->>K: Publish PaymentRequestedEvent
	K->>Pay: Debit customer's wallet
	Pay->>K: Publish PaymentSucceededEvent from PaymentDb outbox
	K->>OS: Payment outcome
	OS->>ODB: Set order Confirmed and payment ID
	UI->>GW: GET /api/orders/{id} (poll)
	OS-->>UI: Confirmed + amount + payment status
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

	UI->>OS: POST /api/orders + JWT
	OS->>ODB: Save Pending order and order outbox
	OS->>K: Publish OrderCreatedEvent
	K->>IS: Deliver order request
	IS->>IDB: Product missing or stock below quantity
	Note over IS,IDB: Do not reserve stock or request payment
	IS->>K: Publish StockFailedEvent
	K->>OS: Deliver StockFailedEvent
	OS->>ODB: Set order Cancelled; save reason
	UI->>OS: GET /api/orders/{id} (owned lookup)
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

From the `Ecommerce` folder:

```powershell
dotnet build .\ECommerce.slnx
```

## Repository layout

```text
.
├── ApiGateway/          YARP routes and gateway health endpoint
├── ECommerceDashboard/  Browser dashboard and Kafka SSE observer
├── InventoryService/   Product API, stock logic, and OrderCreated consumer
├── OrderService/       Customer-owned order API and inventory/payment saga consumers
├── Payment/             Wallet, payment, refund API and payment request consumer
├── Shared.Contracts/    Integration events and generic outbox publisher
├── UserService/        Customer API and outbox-backed event producer
├── docker-compose.yml  Kafka in KRaft mode and Kafka UI
└── ECommerce.slnx      Solution project list
```
