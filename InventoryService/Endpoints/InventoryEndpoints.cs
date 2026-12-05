using System.Text.Json;
using InventoryService.Data;
using InventoryService.Models;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace InventoryService.Endpoints;

public sealed record CreateProductRequest(string Name, int InitialStock);
public sealed record AddStockRequest(int Quantity);

public static class InventoryEndpoints
{
    public static void MapInventoryEndpoints(this WebApplication app)
    {
        app.MapGet("/api/inventory", async (InventoryDbContext db, CancellationToken cancellationToken) =>
            Results.Ok(await db.Products.AsNoTracking().OrderBy(product => product.Name).ToListAsync(cancellationToken)));

        app.MapGet("/api/inventory/{id:guid}", async (Guid id, InventoryDbContext db, CancellationToken cancellationToken) =>
        {
            var product = await db.Products.AsNoTracking().FirstOrDefaultAsync(candidate => candidate.Id == id, cancellationToken);
            return product is null ? Results.NotFound() : Results.Ok(product);
        });

        app.MapPost("/api/inventory", async (CreateProductRequest request, InventoryDbContext db, CancellationToken cancellationToken) =>
        {
            if (string.IsNullOrWhiteSpace(request.Name) || request.Name.Length > 200 || request.InitialStock < 0)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    [nameof(request.Name)] = string.IsNullOrWhiteSpace(request.Name) || request.Name.Length > 200 ? ["Name is required and must be at most 200 characters."] : [],
                    [nameof(request.InitialStock)] = request.InitialStock < 0 ? ["Initial stock cannot be negative."] : []
                }.Where(entry => entry.Value.Length > 0).ToDictionary(entry => entry.Key, entry => entry.Value));
            }

            var product = new Product { Id = Guid.NewGuid(), Name = request.Name.Trim(), AvailableStock = request.InitialStock };
            var productCreated = new ProductCreatedEvent(
                EventId: Guid.NewGuid(),
                OccurredOnUtc: DateTime.UtcNow,
                ProductId: product.Id,
                Name: product.Name,
                InitialStock: product.AvailableStock);
            var outboxMessage = new OutboxMessage
            {
                Id = productCreated.EventId,
                Topic = "inventory-events",
                Key = product.Id.ToString(),
                EventType = nameof(ProductCreatedEvent),
                Payload = JsonSerializer.Serialize(productCreated),
                OccurredOnUtc = productCreated.OccurredOnUtc
            };

            db.Products.Add(product);
            db.OutboxMessages.Add(outboxMessage);
            await db.SaveChangesAsync(cancellationToken);
            return Results.Created($"/api/inventory/{product.Id}", product);
        });

        app.MapPost("/api/inventory/{id:guid}/stock", async (Guid id, AddStockRequest request, InventoryDbContext db, CancellationToken cancellationToken) =>
        {
            if (request.Quantity <= 0)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    [nameof(request.Quantity)] = ["Quantity must be greater than zero."]
                });
            }

            var product = await db.Products.FirstOrDefaultAsync(candidate => candidate.Id == id, cancellationToken);
            if (product is null)
            {
                return Results.NotFound();
            }

            if (product.AvailableStock > int.MaxValue - request.Quantity)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    [nameof(request.Quantity)] = ["The requested stock exceeds the supported quantity."]
                });
            }

            product.AvailableStock += request.Quantity;
            try
            {
                await db.SaveChangesAsync(cancellationToken);
            }
            catch (DbUpdateConcurrencyException)
            {
                return Results.Conflict(new { message = "Stock changed concurrently. Retry the request." });
            }

            return Results.Ok(product);
        });
    }
}
