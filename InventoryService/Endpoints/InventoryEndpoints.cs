using System.Text.Json;
using InventoryService.Data;
using InventoryService.Models;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace InventoryService.Endpoints;

/// <summary>Contains the name, price, and starting quantity for a new product.</summary>
public sealed record CreateProductRequest(string Name, decimal UnitPrice, int InitialStock);

/// <summary>Contains the quantity to add to a product's available stock.</summary>
public sealed record AddStockRequest(int Quantity);

/// <summary>Contains a valid unit price for an existing product.</summary>
public sealed record UpdateProductPriceRequest(decimal UnitPrice);

/// <summary>Maps the HTTP routes for reading products and changing stock.</summary>
public static class InventoryEndpoints
{
    /// <summary>Registers the inventory API routes on the application.</summary>
    public static void MapInventoryEndpoints(this WebApplication app)
    {
        // Return products in name order without tracking read-only entities.
        app.MapGet("/api/inventory", async (InventoryDbContext db, CancellationToken cancellationToken) =>
            Results.Ok(await db.Products.AsNoTracking().OrderBy(product => product.Name).ToListAsync(cancellationToken)));

        // Find one product by ID, returning 404 when it does not exist.
        app.MapGet("/api/inventory/{id:guid}", async (Guid id, InventoryDbContext db, CancellationToken cancellationToken) =>
        {
            var product = await db.Products.AsNoTracking().FirstOrDefaultAsync(candidate => candidate.Id == id, cancellationToken);
            return product is null ? Results.NotFound() : Results.Ok(product);
        });

        // Save the new product and its creation event in the same database operation.
        app.MapPost("/api/inventory", async (CreateProductRequest request, InventoryDbContext db, CancellationToken cancellationToken) =>
        {
            if (string.IsNullOrWhiteSpace(request.Name) || request.Name.Length > 200 ||
                request.UnitPrice <= 0 || request.UnitPrice > 1_000_000 || decimal.Round(request.UnitPrice, 2) != request.UnitPrice ||
                request.InitialStock < 0)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    [nameof(request.Name)] = string.IsNullOrWhiteSpace(request.Name) || request.Name.Length > 200 ? ["Name is required and must be at most 200 characters."] : [],
                    [nameof(request.UnitPrice)] = request.UnitPrice <= 0 || request.UnitPrice > 1_000_000 || decimal.Round(request.UnitPrice, 2) != request.UnitPrice ? ["Price must be greater than zero, no more than 1,000,000, and have at most two decimal places."] : [],
                    [nameof(request.InitialStock)] = request.InitialStock < 0 ? ["Initial stock cannot be negative."] : []
                }.Where(entry => entry.Value.Length > 0).ToDictionary(entry => entry.Key, entry => entry.Value));
            }

            var product = new Product
            {
                Id = Guid.NewGuid(),
                Name = request.Name.Trim(),
                UnitPrice = request.UnitPrice,
                AvailableStock = request.InitialStock
            };
            var productCreated = new ProductCreatedEvent(
                EventId: Guid.NewGuid(),
                OccurredOnUtc: DateTime.UtcNow,
                ProductId: product.Id,
                Name: product.Name,
                InitialStock: product.AvailableStock,
                UnitPrice: product.UnitPrice);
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

        // Update the catalog price used by future order payment requests.
        app.MapPut("/api/inventory/{id:guid}/price", async (Guid id, UpdateProductPriceRequest request, InventoryDbContext db, CancellationToken cancellationToken) =>
        {
            if (request.UnitPrice <= 0 || request.UnitPrice > 1_000_000 || decimal.Round(request.UnitPrice, 2) != request.UnitPrice)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    [nameof(request.UnitPrice)] = ["Price must be greater than zero, no more than 1,000,000, and have at most two decimal places."]
                });
            }

            var product = await db.Products.FirstOrDefaultAsync(candidate => candidate.Id == id, cancellationToken);
            if (product is null) return Results.NotFound();
            product.UnitPrice = request.UnitPrice;
            try
            {
                await db.SaveChangesAsync(cancellationToken);
            }
            catch (DbUpdateConcurrencyException)
            {
                return Results.Conflict(new { message = "Product changed concurrently. Refresh and retry." });
            }

            return Results.Ok(product);
        });

        // Add stock safely and report conflicts if another request changed it concurrently.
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
