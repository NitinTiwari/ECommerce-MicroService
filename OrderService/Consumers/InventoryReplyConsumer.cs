using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using OrderService.Data;
using OrderService.Models;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace OrderService.Consumers;

/// <summary>Consumes inventory replies and updates the matching order or quarantines failures.</summary>
public class InventoryReplyConsumer : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _config;
    private readonly ILogger<InventoryReplyConsumer> _logger;
    private readonly IProducer<string, string> _producer;
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    /// <summary>Creates the consumer with database scope, Kafka producer, settings, and logging.</summary>
    public InventoryReplyConsumer(
        IServiceScopeFactory scopeFactory,
        IConfiguration config,
        ILogger<InventoryReplyConsumer> logger,
        IProducer<string, string> producer)
    {
        _scopeFactory = scopeFactory;
        _config = config;
        _logger = logger;
        _producer = producer;
    }

    /// <summary>Processes replies with bounded retries, sends failures to the DLQ, then commits offsets.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _config["Kafka:BootstrapServers"],
            GroupId = _config["Kafka:ConsumerGroupId"] ?? "order-service-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };
        var sourceTopic = _config["Kafka:Topics:InventoryEvents"] ?? "inventory-events";
        var dlqTopic = _config["Kafka:Topics:InventoryEventsDeadLetter"] ?? "inventory-events-dlq";
        var maxProcessingAttempts = Math.Clamp(_config.GetValue("Kafka:DeadLetter:MaxProcessingAttempts", 3), 1, 10);
        var baseRetryDelay = TimeSpan.FromMilliseconds(Math.Clamp(_config.GetValue("Kafka:DeadLetter:RetryDelayMilliseconds", 500), 50, 30000));
        var maxReplayCount = Math.Clamp(_config.GetValue("Kafka:DeadLetter:MaxReplayCount", 3), 0, 20);

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(sourceTopic);
        _logger.LogInformation("Subscribed to inventory reply topic {Topic}; failed messages go to {DeadLetterTopic}.", sourceTopic, dlqTopic);

        try
        {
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

                var replayCount = ReadReplayCount(result.Message.Headers);
                var processingAttempts = 0;
                Exception? failure = null;
                var permanentFailure = false;

                while (processingAttempts < maxProcessingAttempts)
                {
                    stoppingToken.ThrowIfCancellationRequested();
                    processingAttempts++;
                    try
                    {
                        await ProcessMessageAsync(result.Message.Value, result.Message.Headers, stoppingToken);
                        failure = null;
                        break;
                    }
                    catch (JsonException exception)
                    {
                        failure = exception;
                        permanentFailure = true;
                        break;
                    }
                    catch (InvalidDataException exception)
                    {
                        failure = exception;
                        permanentFailure = true;
                        break;
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception exception)
                    {
                        failure = exception;
                        if (processingAttempts < maxProcessingAttempts)
                        {
                            var delay = TimeSpan.FromMilliseconds(Math.Min(
                                baseRetryDelay.TotalMilliseconds * Math.Pow(2, processingAttempts - 1),
                                TimeSpan.FromMinutes(1).TotalMilliseconds));
                            _logger.LogWarning(exception,
                                "Inventory reply {TopicPartitionOffset} failed on attempt {Attempt}/{MaxAttempts}; retrying in {Delay}.",
                                result.TopicPartitionOffset, processingAttempts, maxProcessingAttempts, delay);
                            await Task.Delay(delay, stoppingToken);
                        }
                    }
                }

                if (failure is not null)
                {
                    if (replayCount >= maxReplayCount)
                    {
                        failure = new InvalidDataException(
                            $"Replay limit ({maxReplayCount}) reached. Previous failure: {failure.Message}", failure);
                        permanentFailure = true;
                    }

                    var deadLetter = new InventoryReplyDeadLetter(
                        SourceTopic: result.Topic,
                        SourcePartition: result.Partition.Value,
                        SourceOffset: result.Offset.Value,
                        OriginalKey: result.Message.Key,
                        EventType: ReadEventType(result.Message.Headers),
                        OriginalPayload: result.Message.Value,
                        SourceTimestampUtc: result.Message.Timestamp.UtcDateTime,
                        FailureReason: failure.Message,
                        FailureType: failure.GetType().FullName ?? failure.GetType().Name,
                        ProcessingAttempts: processingAttempts,
                        ReplayCount: replayCount,
                        DeadLetteredAtUtc: DateTime.UtcNow);

                    try
                    {
                        await PublishDeadLetterAsync(dlqTopic, deadLetter, stoppingToken);
                    }
                    catch (Exception publishException)
                    {
                        _logger.LogCritical(publishException,
                            "Could not publish failed inventory reply {TopicPartitionOffset} to {DeadLetterTopic}; the source offset will not be committed and the consumer will stop.",
                            result.TopicPartitionOffset, dlqTopic);
                        throw;
                    }

                    if (permanentFailure)
                    {
                        _logger.LogError(
                            "Permanently invalid inventory reply {TopicPartitionOffset} was quarantined in {DeadLetterTopic} after {Attempts} processing attempt(s). Event type: {EventType}. Reason: {FailureReason}",
                            result.TopicPartitionOffset, dlqTopic, processingAttempts, deadLetter.EventType, deadLetter.FailureReason);
                    }
                    else
                    {
                        _logger.LogError(
                            "Inventory reply {TopicPartitionOffset} was quarantined in {DeadLetterTopic} after {Attempts} failed processing attempts. Event type: {EventType}. Reason: {FailureReason}",
                            result.TopicPartitionOffset, dlqTopic, processingAttempts, deadLetter.EventType, deadLetter.FailureReason);
                    }
                }

                consumer.Commit(result);
            }
        }
        finally
        {
            consumer.Close();
        }
    }

    /// <summary>Validates an inventory event and applies the matching order update.</summary>
    private async Task ProcessMessageAsync(string payload, Headers? headers, CancellationToken cancellationToken)
    {
        var eventType = ReadEventType(headers);
        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

        switch (eventType)
        {
            case nameof(StockReservedEvent):
            {
                var evt = JsonSerializer.Deserialize<StockReservedEvent>(payload, JsonOptions)
                    ?? throw new InvalidDataException("StockReservedEvent payload was empty.");
                if (evt.EventId == Guid.Empty || evt.OrderId == Guid.Empty || evt.ProductId == Guid.Empty ||
                    evt.Quantity <= 0 || evt.UnitPrice <= 0 || decimal.Round(evt.UnitPrice, 2) != evt.UnitPrice)
                {
                    throw new InvalidDataException("StockReservedEvent contains an empty ID or invalid quantity/price.");
                }

                await HandleStockReserved(db, evt, cancellationToken);
                break;
            }
            case nameof(StockFailedEvent):
            {
                var evt = JsonSerializer.Deserialize<StockFailedEvent>(payload, JsonOptions)
                    ?? throw new InvalidDataException("StockFailedEvent payload was empty.");
                if (evt.EventId == Guid.Empty || evt.OrderId == Guid.Empty || string.IsNullOrWhiteSpace(evt.Reason))
                {
                    throw new InvalidDataException("StockFailedEvent contains an empty event/order ID or failure reason.");
                }

                await HandleStockFailed(db, evt, cancellationToken);
                break;
            }
            case nameof(StockReleasedEvent):
            {
                var evt = JsonSerializer.Deserialize<StockReleasedEvent>(payload, JsonOptions)
                    ?? throw new InvalidDataException("StockReleasedEvent payload was empty.");
                if (evt.EventId == Guid.Empty || evt.OrderId == Guid.Empty || evt.ProductId == Guid.Empty || evt.Quantity <= 0)
                    throw new InvalidDataException("StockReleasedEvent contains an invalid identifier or quantity.");
                await HandleStockReleased(db, evt, cancellationToken);
                break;
            }
            default:
                throw new InvalidDataException($"Unsupported or missing inventory event type '{eventType}'.");
        }
    }

    /// <summary>Publishes the failed event and its diagnostic details to the DLQ topic.</summary>
    private async Task PublishDeadLetterAsync(
        string topic,
        InventoryReplyDeadLetter deadLetter,
        CancellationToken cancellationToken)
    {
        var headers = new Headers
        {
            { "event-type", Encoding.UTF8.GetBytes("DeadLetterMessage") },
            { "original-event-type", Encoding.UTF8.GetBytes(deadLetter.EventType) },
            { "source-topic", Encoding.UTF8.GetBytes(deadLetter.SourceTopic) },
            { "source-partition", Encoding.UTF8.GetBytes(deadLetter.SourcePartition.ToString(System.Globalization.CultureInfo.InvariantCulture)) },
            { "source-offset", Encoding.UTF8.GetBytes(deadLetter.SourceOffset.ToString(System.Globalization.CultureInfo.InvariantCulture)) },
            { "processing-attempts", Encoding.UTF8.GetBytes(deadLetter.ProcessingAttempts.ToString(System.Globalization.CultureInfo.InvariantCulture)) },
            { "replay-count", Encoding.UTF8.GetBytes(deadLetter.ReplayCount.ToString(System.Globalization.CultureInfo.InvariantCulture)) },
            { "failure-type", Encoding.UTF8.GetBytes(deadLetter.FailureType) },
            { "failure-reason", Encoding.UTF8.GetBytes(deadLetter.FailureReason) }
        };

        var delivery = await _producer.ProduceAsync(
            topic,
            new Message<string, string>
            {
                Key = deadLetter.OriginalKey!,
                Value = JsonSerializer.Serialize(deadLetter, JsonOptions),
                Headers = headers
            },
            cancellationToken);

        _logger.LogWarning(
            "Published inventory reply from {SourceTopicPartitionOffset} to dead-letter record {DeadLetterTopicPartitionOffset}.",
            $"{deadLetter.SourceTopic}[{deadLetter.SourcePartition}]@{deadLetter.SourceOffset}",
            delivery.TopicPartitionOffset);
    }

    /// <summary>Reads the event type from the Kafka message headers.</summary>
    private static string ReadEventType(Headers? headers)
    {
        var header = headers?.FirstOrDefault(candidate => candidate.Key == "event-type");
        return header is null ? string.Empty : Encoding.UTF8.GetString(header.GetValueBytes());
    }

    /// <summary>Reads the replay count header, treating missing or invalid values as zero.</summary>
    private static int ReadReplayCount(Headers? headers)
    {
        var header = headers?.FirstOrDefault(candidate => candidate.Key == "dlq-replay-count");
        if (header is null)
        {
            return 0;
        }

        return int.TryParse(Encoding.UTF8.GetString(header.GetValueBytes()), out var count) && count >= 0
            ? count
            : 0;
    }

    /// <summary>Starts wallet payment after stock is reserved and its catalog price is known.</summary>
    private static async Task HandleStockReserved(OrderDbContext db, StockReservedEvent evt, CancellationToken ct)
    {
        if (await db.ProcessedEvents.AnyAsync(item => item.EventId == evt.EventId, ct))
            return;

        var order = await db.Orders.FirstOrDefaultAsync(item => item.Id == evt.OrderId, ct);
        if (order is not null && order.Status == OrderStatus.Pending)
        {
            order.TotalAmount = checked(evt.UnitPrice * order.Quantity);
            order.PaymentStatus = "Pending";
            order.Status = OrderStatus.PaymentPending;
            var paymentRequest = new PaymentRequestedEvent(
                Guid.NewGuid(), DateTime.UtcNow, order.Id, order.UserId, order.PaymentMethodId, order.TotalAmount);
            db.OutboxMessages.Add(new OutboxMessage
            {
                Id = paymentRequest.EventId,
                Topic = "payment-requests",
                Key = order.Id.ToString(),
                EventType = nameof(PaymentRequestedEvent),
                Payload = JsonSerializer.Serialize(paymentRequest),
                OccurredOnUtc = paymentRequest.OccurredOnUtc
            });
        }

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId, ProcessedOnUtc = DateTime.UtcNow });
        await db.SaveChangesAsync(ct);
    }

    /// <summary>Records a stock-release confirmation once without changing the payment-failed order state.</summary>
    private static async Task HandleStockReleased(OrderDbContext db, StockReleasedEvent evt, CancellationToken ct)
    {
        if (await db.ProcessedEvents.AnyAsync(item => item.EventId == evt.EventId, ct))
            return;

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId, ProcessedOnUtc = DateTime.UtcNow });
        await db.SaveChangesAsync(ct);
    }

    /// <summary>Cancels a pending order once for a stock-failed event.</summary>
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
