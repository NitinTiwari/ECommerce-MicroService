namespace Payment.Models;

/// <summary>Records every wallet credit or debit as an immutable ledger entry.</summary>
public sealed class WalletLedgerEntry
{
    public Guid Id { get; set; }
    public Guid WalletAccountId { get; set; }
    public Guid? PaymentId { get; set; }
    public Guid? RefundId { get; set; }
    public string Type { get; set; } = string.Empty;
    public decimal Amount { get; set; }
    public decimal BalanceAfter { get; set; }
    public string IdempotencyKey { get; set; } = string.Empty;
    public DateTime CreatedAtUtc { get; set; } = DateTime.UtcNow;
}
