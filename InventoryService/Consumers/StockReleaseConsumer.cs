using System.Text.Json;
using Confluent.Kafka;
using InventoryService.Data;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace InventoryService.Consumers;

/// <summary>Restores stock when a wallet payment fails after reservation.</summary>
public sealed class StockReleaseConsumer(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<StockReleaseConsumer> logger) : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    /// <summary>Consumes stock-release commands and commits after the inventory transaction succeeds.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"],
            GroupId = "inventory-stock-release-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };
        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(configuration["Kafka:Topics:InventoryCommands"] ?? "inventory-commands");

        while (!stoppingToken.IsCancellationRequested)
        {
            ConsumeResult<string, string> result;
            try
            {
                result = consumer.Consume(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(exception, "Inventory command consumer failed while reading Kafka.");
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                continue;
            }

            try
            {
                var evt = JsonSerializer.Deserialize<StockReleaseRequestedEvent>(result.Message.Value, JsonOptions)
                    ?? throw new InvalidDataException("Stock release payload was empty.");
                await ApplyAsync(evt, stoppingToken);
                consumer.Commit(result);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(exception, "Stock release {Offset} failed; retrying the same Kafka offset.", result.TopicPartitionOffset);
                consumer.Seek(result.TopicPartitionOffset);
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }
        }
    }

    /// <summary>Restores the reserved quantity once and records completion in the inventory outbox.</summary>
    private async Task ApplyAsync(StockReleaseRequestedEvent evt, CancellationToken ct)
    {
        if (evt.EventId == Guid.Empty || evt.OrderId == Guid.Empty || evt.ProductId == Guid.Empty || evt.Quantity <= 0)
            throw new InvalidDataException("Stock release event contains an invalid identifier or quantity.");

        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<InventoryDbContext>();
        await using var transaction = await db.Database.BeginTransactionAsync(ct);
        if (await db.ProcessedEvents.AnyAsync(item => item.EventId == evt.EventId, ct))
        {
            await transaction.CommitAsync(ct);
            return;
        }

        var product = await db.Products.FirstOrDefaultAsync(item => item.Id == evt.ProductId, ct)
            ?? throw new InvalidDataException($"Product '{evt.ProductId}' was not found for stock release.");
        if (product.AvailableStock > int.MaxValue - evt.Quantity)
            throw new InvalidOperationException("Stock release would exceed the supported inventory quantity.");

        product.AvailableStock += evt.Quantity;
        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId, ProcessedOnUtc = DateTime.UtcNow });
        var released = new StockReleasedEvent(
            Guid.NewGuid(), DateTime.UtcNow, evt.OrderId, evt.ProductId, evt.Quantity);
        db.OutboxMessages.Add(new OutboxMessage
        {
            Id = released.EventId,
            Topic = "inventory-events",
            Key = evt.OrderId.ToString(),
            EventType = nameof(StockReleasedEvent),
            Payload = JsonSerializer.Serialize(released),
            OccurredOnUtc = released.OccurredOnUtc
        });
        await db.SaveChangesAsync(ct);
        await transaction.CommitAsync(ct);
        logger.LogInformation("Restored {Quantity} units of product {ProductId} for order {OrderId}.",
            evt.Quantity, evt.ProductId, evt.OrderId);
    }
}
