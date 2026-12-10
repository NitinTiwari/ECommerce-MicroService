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
    int Quantity,
    Guid? PaymentMethodId) : IIntegrationEvent;

/// <summary>Confirms that stock was reserved for an order.</summary>
public record StockReservedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    Guid ProductId,
    int Quantity,
    decimal UnitPrice) : IIntegrationEvent;

/// <summary>Requests a wallet debit after inventory has reserved an order.</summary>
public record PaymentRequestedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    Guid UserId,
    Guid? PaymentMethodId,
    decimal Amount) : IIntegrationEvent;

/// <summary>Confirms a successful wallet debit to OrderService.</summary>
public record PaymentSucceededEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid PaymentId,
    Guid OrderId,
    Guid UserId,
    decimal Amount) : IIntegrationEvent;

/// <summary>Reports a declined wallet payment to OrderService.</summary>
public record PaymentFailedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid PaymentId,
    Guid OrderId,
    Guid UserId,
    decimal Amount,
    string Reason) : IIntegrationEvent;

/// <summary>Reports a completed partial or full refund to OrderService.</summary>
public record PaymentRefundedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid PaymentId,
    Guid OrderId,
    Guid UserId,
    decimal RefundAmount,
    decimal TotalRefundedAmount,
    decimal PaymentAmount,
    string PaymentStatus) : IIntegrationEvent;

/// <summary>Asks InventoryService to return stock after a declined payment.</summary>
public record StockReleaseRequestedEvent(
    Guid EventId,
    DateTime OccurredOnUtc,
    Guid OrderId,
    Guid ProductId,
    int Quantity) : IIntegrationEvent;

/// <summary>Confirms stock was returned after a declined payment.</summary>
public record StockReleasedEvent(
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
    int InitialStock,
    decimal UnitPrice) : IIntegrationEvent;

