namespace OrderService.Models;

/// <summary>Describes an order as it moves through stock, payment, and refund steps.</summary>
public enum OrderStatus
{
    Pending = 0,
    Confirmed = 1,
    Cancelled = 2,
    PaymentPending = 3,
    PaymentFailed = 4,
    PartiallyRefunded = 5,
    Refunded = 6
}

/// <summary>Stores the order snapshot and its current payment-saga outcome.</summary>
public sealed class Order
{
    public Guid Id { get; set; }
    public Guid UserId { get; set; }
    public Guid ProductId { get; set; }
    public Guid? PaymentMethodId { get; set; }
    public Guid? PaymentId { get; set; }
    public int Quantity { get; set; }
    public decimal TotalAmount { get; set; }
    public decimal RefundedAmount { get; set; }
    public string PaymentStatus { get; set; } = "AwaitingInventory";
    public OrderStatus Status { get; set; } = OrderStatus.Pending;
    public string? CancellationReason { get; set; }
    public DateTime CreatedAtUtc { get; set; } = DateTime.UtcNow;
}
