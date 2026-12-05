using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using OrderService.Data;
using OrderService.Models;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace OrderService.Consumers;

public class InventoryReplyConsumer : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _config;
    private readonly ILogger<InventoryReplyConsumer> _logger;

    public InventoryReplyConsumer(
        IServiceScopeFactory scopeFactory,
        IConfiguration config,
        ILogger<InventoryReplyConsumer> logger)
    {
        _scopeFactory = scopeFactory;
        _config = config;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _config["Kafka:BootstrapServers"],
            GroupId = "order-service-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe("inventory-events");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(stoppingToken);
                var eventTypeHeader = result.Message.Headers.FirstOrDefault(h => h.Key == "event-type");
                var eventType = eventTypeHeader != null
                    ? Encoding.UTF8.GetString(eventTypeHeader.GetValueBytes())
                    : string.Empty;

                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

                if (eventType == nameof(StockReservedEvent))
                {
                    var evt = JsonSerializer.Deserialize<StockReservedEvent>(result.Message.Value)!;
                    await HandleStockReserved(db, evt, stoppingToken);
                }
                else if (eventType == nameof(StockFailedEvent))
                {
                    var evt = JsonSerializer.Deserialize<StockFailedEvent>(result.Message.Value)!;
                    await HandleStockFailed(db, evt, stoppingToken);
                }

                consumer.Commit(result);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error consuming inventory-events.");
                await Task.Delay(1000, stoppingToken);
            }
        }
    }

    private static async Task HandleStockReserved(OrderDbContext db, StockReservedEvent evt, CancellationToken ct)
    {
        if (await db.ProcessedEvents.AnyAsync(x => x.EventId == evt.EventId, ct))
            return;

        var order = await db.Orders.FirstOrDefaultAsync(o => o.Id == evt.OrderId, ct);
        if (order != null && order.Status == OrderStatus.Pending)
        {
            order.Status = OrderStatus.Confirmed;
        }

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId, ProcessedOnUtc = DateTime.UtcNow });
        await db.SaveChangesAsync(ct);
    }

    private static async Task HandleStockFailed(OrderDbContext db, StockFailedEvent evt, CancellationToken ct)
    {
        if (await db.ProcessedEvents.AnyAsync(x => x.EventId == evt.EventId, ct))
            return;

        var order = await db.Orders.FirstOrDefaultAsync(o => o.Id == evt.OrderId, ct);
        if (order != null && order.Status == OrderStatus.Pending)
        {
            order.Status = OrderStatus.Cancelled;
            order.CancellationReason = evt.Reason;
        }

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId, ProcessedOnUtc = DateTime.UtcNow });
        await db.SaveChangesAsync(ct);
    }
}
