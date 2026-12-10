using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using OrderService.Data;
using OrderService.Models;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace OrderService.Consumers;

/// <summary>Consumes payment outcomes and completes or compensates the order saga.</summary>
public sealed class PaymentEventConsumer(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<PaymentEventConsumer> logger) : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    /// <summary>Applies payment outcomes and commits offsets after the OrderDb transaction succeeds.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"],
            GroupId = "order-payment-events-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };
        var topic = configuration["Kafka:Topics:PaymentEvents"] ?? "payment-events";
        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(topic);
        logger.LogInformation("OrderService subscribed to {Topic}.", topic);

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
                logger.LogError(exception, "Payment event consumer failed while reading Kafka.");
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                continue;
            }

            try
            {
                var eventTypeHeader = result.Message.Headers?.FirstOrDefault(header => header.Key == "event-type");
                var eventType = eventTypeHeader is null
                    ? string.Empty
                    : System.Text.Encoding.UTF8.GetString(eventTypeHeader.GetValueBytes());
                await ProcessAsync(eventType, result.Message.Value, stoppingToken);
                consumer.Commit(result);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(exception, "Payment event {Offset} failed; retrying the same Kafka offset.", result.TopicPartitionOffset);
                consumer.Seek(result.TopicPartitionOffset);
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }
        }
    }

    /// <summary>Updates the owned order and writes any inventory compensation to OrderDb's outbox.</summary>
    private async Task ProcessAsync(string eventType, string payload, CancellationToken ct)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
        await using var transaction = await db.Database.BeginTransactionAsync(ct);

        Guid eventId;
        Guid orderId;
        Guid paymentId;
        Guid userId;
        switch (eventType)
        {
            case nameof(PaymentSucceededEvent):
            {
                var evt = JsonSerializer.Deserialize<PaymentSucceededEvent>(payload, JsonOptions)
                    ?? throw new InvalidDataException("PaymentSucceededEvent payload was empty.");
                eventId = evt.EventId;
                orderId = evt.OrderId;
                paymentId = evt.PaymentId;
                userId = evt.UserId;
                var order = await GetOrderAsync(db, orderId, ct);
                if (order.UserId != userId) throw new InvalidDataException("Payment user does not match order owner.");
                if (order.Status == OrderStatus.PaymentPending)
                {
                    order.PaymentId = paymentId;
                    order.TotalAmount = evt.Amount;
                    order.PaymentStatus = "Succeeded";
                    order.Status = OrderStatus.Confirmed;
                }
                break;
            }
            case nameof(PaymentFailedEvent):
            {
                var evt = JsonSerializer.Deserialize<PaymentFailedEvent>(payload, JsonOptions)
                    ?? throw new InvalidDataException("PaymentFailedEvent payload was empty.");
                eventId = evt.EventId;
                orderId = evt.OrderId;
                paymentId = evt.PaymentId;
                userId = evt.UserId;
                var order = await GetOrderAsync(db, orderId, ct);
                if (order.UserId != userId) throw new InvalidDataException("Payment user does not match order owner.");
                if (order.Status == OrderStatus.PaymentPending)
                {
                    order.PaymentId = paymentId;
                    order.TotalAmount = evt.Amount;
                    order.PaymentStatus = "Failed";
                    order.Status = OrderStatus.PaymentFailed;
                    order.CancellationReason = evt.Reason;
                    var release = new StockReleaseRequestedEvent(
                        Guid.NewGuid(), DateTime.UtcNow, order.Id, order.ProductId, order.Quantity);
                    db.OutboxMessages.Add(CreateOutbox(release));
                }
                break;
            }
            case nameof(PaymentRefundedEvent):
            {
                var evt = JsonSerializer.Deserialize<PaymentRefundedEvent>(payload, JsonOptions)
                    ?? throw new InvalidDataException("PaymentRefundedEvent payload was empty.");
                eventId = evt.EventId;
                orderId = evt.OrderId;
                paymentId = evt.PaymentId;
                userId = evt.UserId;
                var order = await GetOrderAsync(db, orderId, ct);
                if (order.UserId != userId) throw new InvalidDataException("Payment user does not match order owner.");
                order.PaymentId = paymentId;
                order.TotalAmount = evt.PaymentAmount;
                order.RefundedAmount = evt.TotalRefundedAmount;
                order.PaymentStatus = evt.PaymentStatus;
                order.Status = evt.PaymentStatus == "Refunded"
                    ? OrderStatus.Refunded
                    : OrderStatus.PartiallyRefunded;
                break;
            }
            default:
                throw new InvalidDataException($"Unsupported payment event type '{eventType}'.");
        }

        if (eventId == Guid.Empty || orderId == Guid.Empty || paymentId == Guid.Empty || userId == Guid.Empty)
            throw new InvalidDataException("Payment event contains an empty required identifier.");
        if (await db.ProcessedEvents.AnyAsync(item => item.EventId == eventId, ct))
        {
            await transaction.CommitAsync(ct);
            return;
        }

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = eventId, ProcessedOnUtc = DateTime.UtcNow });
        await db.SaveChangesAsync(ct);
        await transaction.CommitAsync(ct);
        logger.LogInformation("Applied {EventType} for order {OrderId}.", eventType, orderId);
    }

    /// <summary>Loads an order or fails explicitly so the event is not silently discarded.</summary>
    private static async Task<Order> GetOrderAsync(OrderDbContext db, Guid orderId, CancellationToken ct) =>
        await db.Orders.FirstOrDefaultAsync(order => order.Id == orderId, ct)
        ?? throw new InvalidDataException($"Order '{orderId}' was not found for its payment event.");

    /// <summary>Stores an inventory compensation event alongside the order status update.</summary>
    private static OutboxMessage CreateOutbox(StockReleaseRequestedEvent evt) => new()
    {
        Id = evt.EventId,
        Topic = "inventory-commands",
        Key = evt.OrderId.ToString(),
        EventType = nameof(StockReleaseRequestedEvent),
        Payload = JsonSerializer.Serialize(evt),
        OccurredOnUtc = evt.OccurredOnUtc
    };
}
