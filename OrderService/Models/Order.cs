namespace OrderService.Models;

/// <summary>Describes the current outcome of an order's stock reservation.</summary>
public enum OrderStatus
{
    Pending,
    Confirmed,
    Cancelled
}

/// <summary>Represents an order as it moves through asynchronous stock reservation.</summary>
public class Order
{
    public Guid Id { get; set; }
    public Guid UserId { get; set; }
    public Guid ProductId { get; set; }
    public int Quantity { get; set; }
    public OrderStatus Status { get; set; } = OrderStatus.Pending;
    public string? CancellationReason { get; set; }
    public DateTime CreatedAtUtc { get; set; } = DateTime.UtcNow;
}
