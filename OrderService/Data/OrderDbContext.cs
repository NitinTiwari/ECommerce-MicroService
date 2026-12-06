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

    /// <summary>Sets the processed-event primary key and outbox lookup index.</summary>
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ProcessedEvent>().HasKey(x => x.EventId);
        modelBuilder.Entity<OutboxMessage>().HasIndex(x => x.ProcessedOnUtc);
    }
}
