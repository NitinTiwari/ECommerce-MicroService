using Microsoft.EntityFrameworkCore;
using Shared.Contracts.Outbox;
using UserService.Models;

namespace UserService.Data;

/// <summary>Configures the UserService database entities and constraints.</summary>
public class UserDbContext : DbContext
{
    /// <summary>Creates a context using the configured database options.</summary>
    public UserDbContext(DbContextOptions<UserDbContext> options) : base(options) { }

    public DbSet<User> Users => Set<User>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    /// <summary>Sets user field limits, unique email constraint, and outbox lookup index.</summary>
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<User>(entity =>
        {
            entity.HasKey(user => user.Id);
            entity.Property(user => user.FullName).IsRequired().HasMaxLength(200);
            entity.Property(user => user.Email).IsRequired().HasMaxLength(320);
            entity.Property(user => user.PasswordHash).HasMaxLength(500);
            entity.HasIndex(user => user.Email).IsUnique();
        });

        modelBuilder.Entity<OutboxMessage>().HasIndex(message => message.ProcessedOnUtc);
    }
}
