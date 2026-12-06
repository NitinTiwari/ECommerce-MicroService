using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts;
using Shared.Contracts.Outbox;
using UserService.Data;
using UserService.Models;

namespace UserService.Endpoints;

/// <summary>Contains the fields required to register a customer.</summary>
public record CreateUserRequest(string FullName, string Email);

/// <summary>Maps the HTTP routes for creating and reading customers.</summary>
public static class UserEndpoints
{
    /// <summary>Registers the customer API routes on the application.</summary>
    public static void MapUserEndpoints(this WebApplication app)
    {
        // Return customers in name order without tracking read-only entities.
        app.MapGet("/api/users", async (UserDbContext db, CancellationToken cancellationToken) =>
            Results.Ok(await db.Users.AsNoTracking().OrderBy(user => user.FullName).ToListAsync(cancellationToken)));

        // Validate and save the customer and its event together in the database.
        app.MapPost("/api/users", async (CreateUserRequest req, UserDbContext db, IConfiguration configuration, CancellationToken cancellationToken) =>
        {
            if (string.IsNullOrWhiteSpace(req.FullName) || req.FullName.Length > 200 ||
                string.IsNullOrWhiteSpace(req.Email) || req.Email.Length > 320 || !System.Net.Mail.MailAddress.TryCreate(req.Email, out _))
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    [nameof(req.FullName)] = string.IsNullOrWhiteSpace(req.FullName) || req.FullName.Length > 200 ? ["Full name is required and must be at most 200 characters."] : [],
                    [nameof(req.Email)] = string.IsNullOrWhiteSpace(req.Email) || req.Email.Length > 320 || !System.Net.Mail.MailAddress.TryCreate(req.Email, out _) ? ["A valid email address of at most 320 characters is required."] : []
                }.Where(entry => entry.Value.Length > 0).ToDictionary(entry => entry.Key, entry => entry.Value));
            }

            var normalizedEmail = req.Email.Trim();
            if (await db.Users.AnyAsync(user => user.Email == normalizedEmail, cancellationToken))
            {
                return Results.Conflict(new { message = "A user with this email already exists." });
            }

            var user = new User
            {
                Id = Guid.NewGuid(),
                FullName = req.FullName.Trim(),
                Email = normalizedEmail
            };

            var evt = new UserCreatedEvent(
                EventId: Guid.NewGuid(),
                OccurredOnUtc: DateTime.UtcNow,
                UserId: user.Id,
                FullName: user.FullName,
                Email: user.Email);

            var outbox = new OutboxMessage
            {
                Id = evt.EventId,
                Topic = configuration["Kafka:Topics:UserCreated"] ?? "user-events",
                Key = user.Id.ToString(),
                EventType = nameof(UserCreatedEvent),
                Payload = JsonSerializer.Serialize(evt),
                OccurredOnUtc = evt.OccurredOnUtc
            };

            db.Users.Add(user);
            db.OutboxMessages.Add(outbox);
            await db.SaveChangesAsync(cancellationToken);

            return Results.Created($"/api/users/{user.Id}", user);
        });

        // Find one customer by ID, returning 404 when it does not exist.
        app.MapGet("/api/users/{id:guid}", async (Guid id, UserDbContext db, CancellationToken cancellationToken) =>
        {
            var user = await db.Users.AsNoTracking().FirstOrDefaultAsync(u => u.Id == id, cancellationToken);
            return user is not null ? Results.Ok(user) : Results.NotFound();
        });
    }
}
