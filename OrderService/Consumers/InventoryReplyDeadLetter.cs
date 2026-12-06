namespace OrderService.Consumers;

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
