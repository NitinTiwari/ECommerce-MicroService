using Confluent.Kafka;
using InventoryService.Consumers;
using InventoryService.Data;
using InventoryService.Endpoints;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts.Outbox;

// Register InventoryService dependencies and its HTTP API.
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddOpenApi();

var connectionString = builder.Configuration.GetConnectionString("DefaultConnection")
    ?? throw new InvalidOperationException("ConnectionStrings:DefaultConnection is required.");
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"]
    ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");
builder.Services.AddDbContext<InventoryDbContext>(options => options.UseSqlServer(connectionString));
builder.Services.AddSingleton<IProducer<string, string>>(_ => new ProducerBuilder<string, string>(new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true
}).Build());
builder.Services.AddHostedService<OutboxPublisherWorker<InventoryDbContext>>();
builder.Services.AddHostedService<OrderCreatedConsumer>();
builder.Services.AddHostedService<StockReleaseConsumer>();

var app = builder.Build();

// Create the local database before accepting requests.
await using (var scope = app.Services.CreateAsyncScope())
{
    var db = scope.ServiceProvider.GetRequiredService<InventoryDbContext>();
    await db.Database.EnsureCreatedAsync();
    await db.Database.ExecuteSqlRawAsync("""
        IF COL_LENGTH('dbo.Products', 'UnitPrice') IS NULL
            ALTER TABLE dbo.Products ADD UnitPrice decimal(18,2) NOT NULL CONSTRAINT DF_Products_UnitPrice DEFAULT (0);
        """);
}
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}
app.MapGet("/health", () => Results.Ok(new { status = "healthy" }));
app.MapInventoryEndpoints();
app.Run();
