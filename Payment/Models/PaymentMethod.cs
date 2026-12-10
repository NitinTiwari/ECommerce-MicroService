namespace Payment.Models;

/// <summary>Represents a payment source reference without storing card or bank credentials.</summary>
public sealed class PaymentMethod
{
    public Guid Id { get; set; }
    public Guid UserId { get; set; }
    public Guid WalletAccountId { get; set; }
    public string Type { get; set; } = "Wallet";
    public string DisplayName { get; set; } = "Wallet balance";
    public bool IsDefault { get; set; } = true;
    public bool IsActive { get; set; } = true;
    public DateTime CreatedAtUtc { get; set; } = DateTime.UtcNow;
}
