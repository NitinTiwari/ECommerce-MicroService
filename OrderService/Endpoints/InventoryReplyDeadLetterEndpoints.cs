using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using OrderService.Consumers;

namespace OrderService.Endpoints;

/// <summary>Maps Development-only endpoints for inspecting and replaying inventory DLQ messages.</summary>
public static class InventoryReplyDeadLetterEndpoints
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    /// <summary>Registers the DLQ list and replay routes.</summary>
    public static void MapInventoryReplyDeadLetterEndpoints(this WebApplication app)
    {
        var group = app.MapGroup("/api/admin/inventory-events/dlq");

        // Read a bounded number of DLQ messages for dashboard inspection.
        group.MapGet("", (int? limit, IConfiguration configuration) =>
        {
            var maximum = Math.Clamp(limit ?? 50, 1, 200);
            var topic = GetDeadLetterTopic(configuration);
            var consumerConfig = CreateConsumerConfig(configuration);
            using var adminClient = new AdminClientBuilder(new AdminClientConfig
            {
                BootstrapServers = consumerConfig.BootstrapServers
            }).Build();
            var metadata = adminClient.GetMetadata(topic, TimeSpan.FromSeconds(5));
            using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
            var topicMetadata = metadata.Topics.SingleOrDefault(candidate => candidate.Topic == topic)
                ?? throw new InvalidOperationException($"Kafka topic '{topic}' was not returned in metadata.");
            if (topicMetadata.Error.IsError)
            {
                throw new KafkaException(topicMetadata.Error);
            }

            var partitions = topicMetadata.Partitions
                .Select(partition => new TopicPartitionOffset(new TopicPartition(topic, partition.PartitionId), Offset.Beginning))
                .ToArray();
            if (partitions.Length == 0)
            {
                return Results.Ok(Array.Empty<DeadLetterListItem>());
            }

            consumer.Assign(partitions);
            var messages = new List<DeadLetterListItem>(maximum);
            var idleDeadline = DateTime.UtcNow.AddSeconds(1);
            while (messages.Count < maximum && DateTime.UtcNow < idleDeadline)
            {
                var result = consumer.Consume(TimeSpan.FromMilliseconds(200));
                if (result is null)
                {
                    continue;
                }

                idleDeadline = DateTime.UtcNow.AddMilliseconds(500);
                var deadLetter = JsonSerializer.Deserialize<InventoryReplyDeadLetter>(result.Message.Value, JsonOptions)
                    ?? throw new InvalidDataException($"DLQ record at {result.TopicPartitionOffset} contains an empty payload.");
                messages.Add(new DeadLetterListItem(
                    result.Partition.Value,
                    result.Offset.Value,
                    deadLetter.SourceTopic,
                    deadLetter.SourcePartition,
                    deadLetter.SourceOffset,
                    deadLetter.OriginalKey,
                    deadLetter.EventType,
                    deadLetter.OriginalPayload,
                    deadLetter.FailureReason,
                    deadLetter.FailureType,
                    deadLetter.ProcessingAttempts,
                    deadLetter.ReplayCount,
                    deadLetter.DeadLetteredAtUtc));
            }

            return Results.Ok(messages.OrderByDescending(message => message.DeadLetteredAtUtc).ToArray());
        });

        // Republish the selected DLQ record to its original Kafka topic.
        group.MapPost("/{partition:int}/{offset:long}/replay", async (
            int partition,
            long offset,
            IConfiguration configuration,
            IProducer<string, string> producer,
            ILoggerFactory loggerFactory,
            CancellationToken cancellationToken) =>
        {
            if (partition < 0 || offset < 0)
            {
                return Results.BadRequest(new { message = "Partition and offset must be non-negative." });
            }

            var deadLetterTopic = GetDeadLetterTopic(configuration);
            var consumerConfig = CreateConsumerConfig(configuration);
            using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
            var sourcePosition = new TopicPartitionOffset(deadLetterTopic, partition, offset);
            consumer.Assign(sourcePosition);
            var result = consumer.Consume(TimeSpan.FromSeconds(5));
            if (result is null || result.Partition.Value != partition || result.Offset.Value != offset)
            {
                return Results.NotFound(new { message = "No DLQ message exists at that partition and offset." });
            }

            var deadLetter = JsonSerializer.Deserialize<InventoryReplyDeadLetter>(result.Message.Value, JsonOptions);
            if (deadLetter is null)
            {
                return Results.Problem("The selected DLQ record has an invalid envelope and cannot be replayed.", statusCode: StatusCodes.Status422UnprocessableEntity);
            }

            var maxReplayCount = configuration.GetValue("Kafka:DeadLetter:MaxReplayCount", 3);
            if (deadLetter.ReplayCount >= maxReplayCount)
            {
                return Results.Conflict(new { message = $"Replay limit ({maxReplayCount}) reached for this DLQ record." });
            }

            var headers = new Headers
            {
                { "event-type", Encoding.UTF8.GetBytes(deadLetter.EventType) },
                { "dlq-replay-count", Encoding.UTF8.GetBytes((deadLetter.ReplayCount + 1).ToString(System.Globalization.CultureInfo.InvariantCulture)) },
                { "dlq-replayed-from", Encoding.UTF8.GetBytes($"{deadLetterTopic}:{partition}:{offset}") }
            };
            var delivery = await producer.ProduceAsync(
                deadLetter.SourceTopic,
                new Message<string, string>
                {
                    Key = deadLetter.OriginalKey!,
                    Value = deadLetter.OriginalPayload,
                    Headers = headers
                },
                cancellationToken);

            loggerFactory.CreateLogger("InventoryReplyDeadLetterEndpoints").LogWarning(
                "Replayed DLQ message {DlqTopicPartitionOffset} to {SourceTopicPartitionOffset}; replay count {ReplayCount}.",
                result.TopicPartitionOffset,
                delivery.TopicPartitionOffset,
                deadLetter.ReplayCount + 1);

            return Results.Accepted(value: new ReplayResult(
                deadLetter.SourceTopic,
                delivery.Partition.Value,
                delivery.Offset.Value,
                deadLetter.EventType,
                deadLetter.ReplayCount + 1));
        });
    }

    /// <summary>Gets the configured DLQ topic or its local default.</summary>
    private static string GetDeadLetterTopic(IConfiguration configuration) =>
        configuration["Kafka:Topics:InventoryEventsDeadLetter"] ?? "inventory-events-dlq";

    /// <summary>Creates a non-committing consumer used to read specific DLQ offsets.</summary>
    private static ConsumerConfig CreateConsumerConfig(IConfiguration configuration) => new()
    {
        BootstrapServers = configuration["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is required."),
        GroupId = $"order-service-dlq-admin-{Guid.NewGuid():N}",
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = false
    };

    /// <summary>Shapes DLQ data returned to the dashboard list.</summary>
    private sealed record DeadLetterListItem(
        int Partition,
        long Offset,
        string SourceTopic,
        int SourcePartition,
        long SourceOffset,
        string? OriginalKey,
        string EventType,
        string OriginalPayload,
        string FailureReason,
        string FailureType,
        int ProcessingAttempts,
        int ReplayCount,
        DateTime DeadLetteredAtUtc);

    /// <summary>Describes where a replayed event was published.</summary>
    private sealed record ReplayResult(
        string Topic,
        int Partition,
        long Offset,
        string EventType,
        int ReplayCount);
}
