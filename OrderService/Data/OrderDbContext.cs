using Microsoft.EntityFrameworkCore;
using OrderService.Models;
using Shared.Contracts.Outbox;

namespace OrderService.Data;

/// <summary>Configures order, processed-event, and outbox tables for OrderService.</summary>
public class OrderDbContext : DbContext
{
    /// <summary>Creates a context using the configured database options.</summary>
    public OrderDbContext(DbContextOptions<OrderDbContext> options) : base(options) { }

    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<ProcessedEvent> ProcessedEvents => Set<ProcessedEvent>();

    /// <summary>Sets order money precision and event/outbox indexes.</summary>
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(entity =>
        {
            entity.HasKey(order => order.Id);
            entity.Property(order => order.TotalAmount).HasPrecision(18, 2);
            entity.Property(order => order.RefundedAmount).HasPrecision(18, 2);
            entity.Property(order => order.PaymentStatus).HasMaxLength(30).IsRequired();
            entity.Property(order => order.CancellationReason).HasMaxLength(500);
        });

        modelBuilder.Entity<ProcessedEvent>().HasKey(processedEvent => processedEvent.EventId);
        modelBuilder.Entity<OutboxMessage>().HasIndex(message => message.ProcessedOnUtc);
    }
}
