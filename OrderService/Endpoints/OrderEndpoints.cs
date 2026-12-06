using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using OrderService.Data;
using OrderService.Models;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace OrderService.Endpoints;

/// <summary>Contains the customer, product, and quantity needed to create an order.</summary>
public record CreateOrderRequest(Guid UserId, Guid ProductId, int Quantity);

/// <summary>Maps the HTTP routes for creating and reading orders.</summary>
public static class OrderEndpoints
{
    /// <summary>Registers the order API routes on the application.</summary>
    public static void MapOrderEndpoints(this WebApplication app)
    {
        // Return recent orders without tracking read-only entities.
        app.MapGet("/api/orders", async (OrderDbContext db, CancellationToken cancellationToken) =>
            Results.Ok(await db.Orders.AsNoTracking().OrderByDescending(order => order.CreatedAtUtc).ToListAsync(cancellationToken)));

        // Save the pending order and its event together; the outbox worker publishes it later.
        app.MapPost("/api/orders", async (CreateOrderRequest req, OrderDbContext db, CancellationToken cancellationToken) =>
        {
            if (req.UserId == Guid.Empty || req.ProductId == Guid.Empty || req.Quantity <= 0)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    [nameof(req.UserId)] = req.UserId == Guid.Empty ? ["A user ID is required."] : [],
                    [nameof(req.ProductId)] = req.ProductId == Guid.Empty ? ["A product ID is required."] : [],
                    [nameof(req.Quantity)] = req.Quantity <= 0 ? ["Quantity must be greater than zero."] : []
                }.Where(entry => entry.Value.Length > 0).ToDictionary(entry => entry.Key, entry => entry.Value));
            }

            var order = new Order
            {
                Id = Guid.NewGuid(),
                UserId = req.UserId,
                ProductId = req.ProductId,
                Quantity = req.Quantity,
                Status = OrderStatus.Pending
            };

            var evt = new OrderCreatedEvent(
                EventId: Guid.NewGuid(),
                OccurredOnUtc: DateTime.UtcNow,
                OrderId: order.Id,
                UserId: order.UserId,
                ProductId: order.ProductId,
                Quantity: order.Quantity);

            var outbox = new OutboxMessage
            {
                Id = evt.EventId,
                Topic = "order-events",
                Key = order.Id.ToString(),
                EventType = nameof(OrderCreatedEvent),
                Payload = JsonSerializer.Serialize(evt),
                OccurredOnUtc = evt.OccurredOnUtc
            };

            db.Orders.Add(order);
            db.OutboxMessages.Add(outbox);
            await db.SaveChangesAsync(cancellationToken);

            return Results.Accepted($"/api/orders/{order.Id}", new { order.Id, Status = order.Status.ToString() });
        });

        // Return the order's current status and cancellation reason, if present.
        app.MapGet("/api/orders/{id:guid}", async (Guid id, OrderDbContext db, CancellationToken cancellationToken) =>
        {
            var order = await db.Orders.AsNoTracking().FirstOrDefaultAsync(o => o.Id == id, cancellationToken);
            return order is not null
                ? Results.Ok(new
                {
                    order.Id,
                    order.UserId,
                    order.ProductId,
                    order.Quantity,
                    Status = order.Status.ToString(),
                    order.CancellationReason
                })
                : Results.NotFound();
        });
    }
}
