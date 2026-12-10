using System.Text.Json;
using Confluent.Kafka;
using InventoryService.Data;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace InventoryService.Consumers;

/// <summary>Consumes order requests, reserves stock, and stores the inventory reply in the outbox.</summary>
public class OrderCreatedConsumer : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _config;
    private readonly ILogger<OrderCreatedConsumer> _logger;

    /// <summary>Creates the consumer with database scope, Kafka settings, and logging.</summary>
    public OrderCreatedConsumer(
        IServiceScopeFactory scopeFactory,
        IConfiguration config,
        ILogger<OrderCreatedConsumer> logger)
    {
        _scopeFactory = scopeFactory;
        _config = config;
        _logger = logger;
    }

    /// <summary>Reads order events and commits each offset after its database work succeeds.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _config["Kafka:BootstrapServers"],
            GroupId = "inventory-service-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(_config["Kafka:Topics:OrderCreated"] ?? "order-events");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(stoppingToken);
                var evt = JsonSerializer.Deserialize<OrderCreatedEvent>(result.Message.Value)!;

                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<InventoryDbContext>();

                await ProcessOrderCreated(db, evt, stoppingToken);
                consumer.Commit(result);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing OrderCreatedEvent.");
                await Task.Delay(1000, stoppingToken);
            }
        }
    }

    /// <summary>Checks duplicate orders, updates stock, and saves the reply event in the outbox.</summary>
    private static async Task ProcessOrderCreated(
        InventoryDbContext db,
        OrderCreatedEvent evt,
        CancellationToken ct)
    {
        if (await db.ProcessedEvents.AnyAsync(x => x.EventId == evt.EventId, ct))
            return;

        var product = await db.Products.FirstOrDefaultAsync(p => p.Id == evt.ProductId, ct);
        OutboxMessage replyOutbox;

        if (evt.Quantity <= 0)
        {
            var failedEvt = new StockFailedEvent(Guid.NewGuid(), DateTime.UtcNow, evt.OrderId, "Order quantity must be greater than zero");
            replyOutbox = CreateOutbox(evt.OrderId.ToString(), nameof(StockFailedEvent), failedEvt, failedEvt.EventId);
        }
        else if (product == null)
        {
            var failedEvt = new StockFailedEvent(Guid.NewGuid(), DateTime.UtcNow, evt.OrderId, "Product not found");
            replyOutbox = CreateOutbox(evt.OrderId.ToString(), nameof(StockFailedEvent), failedEvt, failedEvt.EventId);
        }
        else if (product.UnitPrice <= 0)
        {
            var failedEvt = new StockFailedEvent(Guid.NewGuid(), DateTime.UtcNow, evt.OrderId, "Product price is not configured");
            replyOutbox = CreateOutbox(evt.OrderId.ToString(), nameof(StockFailedEvent), failedEvt, failedEvt.EventId);
        }
        else if (product.AvailableStock < evt.Quantity)
        {
            var failedEvt = new StockFailedEvent(Guid.NewGuid(), DateTime.UtcNow, evt.OrderId, "Insufficient stock");
            replyOutbox = CreateOutbox(evt.OrderId.ToString(), nameof(StockFailedEvent), failedEvt, failedEvt.EventId);
        }
        else
        {
            product.AvailableStock -= evt.Quantity;

            var reservedEvt = new StockReservedEvent(
                Guid.NewGuid(), DateTime.UtcNow, evt.OrderId, evt.ProductId, evt.Quantity, product.UnitPrice);

            replyOutbox = CreateOutbox(evt.OrderId.ToString(), nameof(StockReservedEvent), reservedEvt, reservedEvt.EventId);
        }

        db.OutboxMessages.Add(replyOutbox);
        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId, ProcessedOnUtc = DateTime.UtcNow });

        await db.SaveChangesAsync(ct);
    }

    /// <summary>Creates the outbox row used to publish an inventory reply.</summary>
    private static OutboxMessage CreateOutbox<T>(string key, string eventType, T payloadObj, Guid eventId) => new()
    {
        Id = eventId,
        Topic = "inventory-events",
        Key = key,
        EventType = eventType,
        Payload = JsonSerializer.Serialize(payloadObj),
        OccurredOnUtc = DateTime.UtcNow
    };
}
