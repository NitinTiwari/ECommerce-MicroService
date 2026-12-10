# Automated tests

Each application/library has an independent MSTest project in the solution:

| Production project | Test project | Current coverage |
| --- | --- | --- |
| `ApiGateway` | `ApiGateway.Tests` | Proxy route authorization policies and destination configuration |
| `ECommerceDashboard` | `ECommerceDashboard.Tests` | Kafka broker/topic configuration and dashboard static entry point |
| `InventoryService` | `InventoryService.Tests` | Product validation/creation, transactional outbox contents, and stock validation |
| `OrderService` | `OrderService.Tests` | Authenticated order creation, input validation, outbox publishing intent, and customer data isolation |
| `Payment` | `Payment.Tests` | Wallet initialization, authorization subject checks, and idempotent wallet top-ups |
| `Shared.Contracts` | `Shared.Contracts.Tests` | Integration-event serialization and outbox record defaults |
| `UserService` | `UserService.Tests` | User validation/creation, outbox contents, sign-up, and login/password verification |

Service endpoint tests use ASP.NET Core TestServer and EF Core's in-memory provider. They do not require SQL Server, Kafka, or external credentials. The in-memory provider does not emulate SQL Server locking, transaction isolation, or concurrency behavior; those scenarios need separate database-backed integration tests.

Run all test projects from the repository root:

```powershell
dotnet test .\ECommerce.slnx
```

Run one project's tests by passing its project file, for example:

```powershell
dotnet test .\Payment.Tests\Payment.Tests.csproj
```
