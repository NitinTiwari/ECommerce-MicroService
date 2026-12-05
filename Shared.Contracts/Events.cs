namespace Shared.Contracts;

public interface IIntegrationEvent
{
    Guid EventId { get; }
    DateTime OccurredOnUtc { get; }
}

public record OrderCreatedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    Guid UserId,
    Guid ProductId,
    int Quantity) : IIntegrationEvent;

public record StockReservedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    Guid ProductId,
    int Quantity) : IIntegrationEvent;

public record StockFailedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    string Reason) : IIntegrationEvent;

public record UserCreatedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid UserId,
    string FullName,
    string Email) : IIntegrationEvent;

public record ProductCreatedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid ProductId,
    string Name,
    int InitialStock) : IIntegrationEvent;

