namespace Shared.Contracts.Outbox;

public class ProcessedEvent
{
    public Guid EventId { get; set; }
    public DateTime ProcessedOnUtc { get; set; }
}
