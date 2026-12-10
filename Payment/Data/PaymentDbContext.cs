using Microsoft.EntityFrameworkCore;
using Payment.Models;
using Shared.Contracts.Outbox;

namespace Payment.Data;

/// <summary>Owns wallet, payment, refund, idempotency, and outbox data for PaymentService.</summary>
public sealed class PaymentDbContext(DbContextOptions<PaymentDbContext> options) : DbContext(options)
{
    public DbSet<WalletAccount> WalletAccounts => Set<WalletAccount>();
    public DbSet<PaymentMethod> PaymentMethods => Set<PaymentMethod>();
    public DbSet<PaymentRecord> Payments => Set<PaymentRecord>();
    public DbSet<PaymentRefund> Refunds => Set<PaymentRefund>();
    public DbSet<WalletLedgerEntry> WalletLedgerEntries => Set<WalletLedgerEntry>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<ProcessedEvent> ProcessedEvents => Set<ProcessedEvent>();

    /// <summary>Configures uniqueness and decimal precision used for safe wallet accounting.</summary>
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<WalletAccount>(entity =>
        {
            entity.HasKey(account => account.Id);
            entity.HasIndex(account => account.UserId).IsUnique();
            entity.Property(account => account.Balance).HasPrecision(18, 2);
            entity.Property(account => account.Currency).HasMaxLength(3).IsRequired();
        });

        modelBuilder.Entity<PaymentMethod>(entity =>
        {
            entity.HasKey(method => method.Id);
            entity.HasIndex(method => new { method.UserId, method.Type }).IsUnique();
            entity.Property(method => method.Type).HasMaxLength(30).IsRequired();
            entity.Property(method => method.DisplayName).HasMaxLength(100).IsRequired();
        });

        modelBuilder.Entity<PaymentRecord>(entity =>
        {
            entity.HasKey(payment => payment.Id);
            entity.HasIndex(payment => payment.OrderId).IsUnique();
            entity.Property(payment => payment.Amount).HasPrecision(18, 2);
            entity.Property(payment => payment.RefundedAmount).HasPrecision(18, 2);
            entity.Property(payment => payment.Currency).HasMaxLength(3).IsRequired();
            entity.Property(payment => payment.FailureReason).HasMaxLength(500);
        });

        modelBuilder.Entity<PaymentRefund>(entity =>
        {
            entity.HasKey(refund => refund.Id);
            entity.HasIndex(refund => new { refund.PaymentId, refund.IdempotencyKey }).IsUnique();
            entity.Property(refund => refund.Amount).HasPrecision(18, 2);
            entity.Property(refund => refund.IdempotencyKey).HasMaxLength(100).IsRequired();
        });

        modelBuilder.Entity<WalletLedgerEntry>(entity =>
        {
            entity.HasKey(entry => entry.Id);
            entity.HasIndex(entry => entry.IdempotencyKey).IsUnique();
            entity.Property(entry => entry.Amount).HasPrecision(18, 2);
            entity.Property(entry => entry.BalanceAfter).HasPrecision(18, 2);
            entity.Property(entry => entry.IdempotencyKey).HasMaxLength(180).IsRequired();
            entity.Property(entry => entry.Type).HasMaxLength(20).IsRequired();
        });

        modelBuilder.Entity<ProcessedEvent>().HasKey(processedEvent => processedEvent.EventId);
        modelBuilder.Entity<OutboxMessage>().HasIndex(message => message.ProcessedOnUtc);
    }
}
