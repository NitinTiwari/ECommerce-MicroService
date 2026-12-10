namespace Payment.Models;

/// <summary>Records a wallet-backed payment attempt for an order.</summary>
public sealed class PaymentRecord
{
    public Guid Id { get; set; }
    public Guid OrderId { get; set; }
    public Guid UserId { get; set; }
    public Guid WalletAccountId { get; set; }
    public Guid? PaymentMethodId { get; set; }
    public decimal Amount { get; set; }
    public decimal RefundedAmount { get; set; }
    public string Currency { get; set; } = "USD";
    public PaymentStatus Status { get; set; }
    public string? FailureReason { get; set; }
    public DateTime CreatedAtUtc { get; set; } = DateTime.UtcNow;
    public DateTime? CompletedAtUtc { get; set; }
}

/// <summary>Describes the outcome and refund state of a wallet payment.</summary>
public enum PaymentStatus
{
    Failed,
    Succeeded,
    PartiallyRefunded,
    Refunded
}
