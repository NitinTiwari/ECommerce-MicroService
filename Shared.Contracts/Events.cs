namespace Shared.Contracts;

/// <summary>Provides the common identity and timestamp for events shared between services.</summary>
public interface IIntegrationEvent
{
    Guid EventId { get; }
    DateTime OccurredOnUtc { get; }
}

/// <summary>Notifies InventoryService that an order needs stock reserved.</summary>
public record OrderCreatedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    Guid UserId,
    Guid ProductId,
    int Quantity) : IIntegrationEvent;

/// <summary>Confirms that stock was reserved for an order.</summary>
public record StockReservedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    Guid ProductId,
    int Quantity) : IIntegrationEvent;

/// <summary>Reports why stock could not be reserved for an order.</summary>
public record StockFailedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    string Reason) : IIntegrationEvent;

/// <summary>Notifies other services that a user was created.</summary>
public record UserCreatedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid UserId,
    string FullName,
    string Email) : IIntegrationEvent;

/// <summary>Notifies other services that a product was created.</summary>
public record ProductCreatedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid ProductId,
    string Name,
    int InitialStock) : IIntegrationEvent;

