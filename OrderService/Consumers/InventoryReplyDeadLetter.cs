namespace OrderService.Consumers;

/// <summary>Preserves a failed inventory reply and its processing details for inspection or replay.</summary>
public sealed record InventoryReplyDeadLetter(
    string SourceTopic,
    int SourcePartition,
    long SourceOffset,
    string? OriginalKey,
    string EventType,
    string OriginalPayload,
    DateTime SourceTimestampUtc,
    string FailureReason,
    string FailureType,
    int ProcessingAttempts,
    int ReplayCount,
    DateTime DeadLetteredAtUtc);
