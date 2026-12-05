# E-Commerce Dashboard

A local dashboard for exercising the User, Inventory, and Order APIs through the API Gateway and observing Kafka messages.

## Run locally

1. Start Kafka and Kafka UI from the solution folder:
   ```powershell
   docker compose up -d
   ```
2. Start `UserService`, `InventoryService`, `OrderService`, and `ApiGateway` in Visual Studio (or start the solution's multiple startup projects).
3. Start `ECommerceDashboard` with its `http` launch profile, or run:
   ```powershell
   dotnet run --project .\ECommerceDashboard\ECommerceDashboard.csproj --launch-profile http
   ```
4. Open <http://localhost:5112>. The dashboard calls the API Gateway at `http://localhost:5111` and its own read-only Kafka consumer reads `user-events`, `order-events`, and `inventory-events`.
5. Kafka UI remains available at <http://localhost:8080>.

## What the dashboard shows

- Create customers and products, restock products, and submit orders.
- Refresh user, inventory, and order data through the gateway.
- Follow asynchronous order status changes from Pending to Confirmed or Cancelled.
- Inspect new Kafka messages, including topic, event type, key payload, partition, and offset. Creating a product publishes `ProductCreatedEvent` to `inventory-events` through the InventoryService outbox.

The event panel shows messages received after its Kafka consumer connects; use Kafka UI to inspect earlier records. The Kafka dashboard consumer uses a unique group ID and does not commit offsets or interfere with the service consumers.
