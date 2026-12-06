namespace Shared.Contracts.Outbox;

/// <summary>Records an event ID already applied by a consumer to prevent duplicate work.</summary>
public class ProcessedEvent
{
    public Guid EventId { get; set; }
    public DateTime ProcessedOnUtc { get; set; }
}
