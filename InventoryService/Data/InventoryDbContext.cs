using InventoryService.Models;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts.Outbox;

namespace InventoryService.Data;

public class InventoryDbContext : DbContext
{
    public InventoryDbContext(DbContextOptions<InventoryDbContext> options) : base(options) { }

    public DbSet<Product> Products => Set<Product>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<ProcessedEvent> ProcessedEvents => Set<ProcessedEvent>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Product>(entity =>
        {
            entity.HasKey(product => product.Id);
            entity.Property(product => product.Name).IsRequired().HasMaxLength(200);
            entity.Property(product => product.RowVersion).IsRowVersion();
        });

        modelBuilder.Entity<ProcessedEvent>().HasKey(processedEvent => processedEvent.EventId);
        modelBuilder.Entity<OutboxMessage>().HasIndex(message => message.ProcessedOnUtc);
    }
}
