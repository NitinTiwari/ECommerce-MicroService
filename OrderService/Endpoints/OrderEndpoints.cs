using System.Security.Claims;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using OrderService.Data;
using OrderService.Models;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace OrderService.Endpoints;

/// <summary>Contains product, quantity, and optional saved wallet method for checkout.</summary>
public sealed record CreateOrderRequest(Guid ProductId, int Quantity, Guid? PaymentMethodId);

/// <summary>Maps customer-owned order creation and status routes.</summary>
public static class OrderEndpoints
{
    /// <summary>Registers JWT-protected order routes and scopes every query to the token subject.</summary>
    public static void MapOrderEndpoints(this WebApplication app)
    {
        var orders = app.MapGroup("/api/orders").RequireAuthorization();

        orders.MapGet("", async (ClaimsPrincipal principal, OrderDbContext db, CancellationToken ct) =>
        {
            if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
            var customerOrders = await db.Orders.AsNoTracking()
                .Where(order => order.UserId == userId)
                .OrderByDescending(order => order.CreatedAtUtc)
                .ToListAsync(ct);
            return Results.Ok(customerOrders);
        });

        orders.MapPost("", async (CreateOrderRequest request, ClaimsPrincipal principal,
            OrderDbContext db, CancellationToken ct) =>
        {
            if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
            if (request.ProductId == Guid.Empty || request.Quantity <= 0)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    [nameof(request.ProductId)] = request.ProductId == Guid.Empty ? ["A product ID is required."] : [],
                    [nameof(request.Quantity)] = request.Quantity <= 0 ? ["Quantity must be greater than zero."] : []
                }.Where(entry => entry.Value.Length > 0).ToDictionary(entry => entry.Key, entry => entry.Value));
            }

            var order = new Order
            {
                Id = Guid.NewGuid(),
                UserId = userId,
                ProductId = request.ProductId,
                PaymentMethodId = request.PaymentMethodId,
                Quantity = request.Quantity,
                Status = OrderStatus.Pending
            };
            var evt = new OrderCreatedEvent(Guid.NewGuid(), DateTime.UtcNow, order.Id,
                order.UserId, order.ProductId, order.Quantity, order.PaymentMethodId);
            db.Orders.Add(order);
            db.OutboxMessages.Add(new OutboxMessage
            {
                Id = evt.EventId,
                Topic = "order-events",
                Key = order.Id.ToString(),
                EventType = nameof(OrderCreatedEvent),
                Payload = JsonSerializer.Serialize(evt),
                OccurredOnUtc = evt.OccurredOnUtc
            });
            await db.SaveChangesAsync(ct);
            return Results.Accepted($"/api/orders/{order.Id}", new
            {
                order.Id,
                Status = order.Status.ToString(),
                Message = "Order accepted; inventory reservation and wallet payment are processing."
            });
        });

        orders.MapGet("/{id:guid}", async (Guid id, ClaimsPrincipal principal,
            OrderDbContext db, CancellationToken ct) =>
        {
            if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
            var order = await db.Orders.AsNoTracking()
                .FirstOrDefaultAsync(candidate => candidate.Id == id && candidate.UserId == userId, ct);
            return order is null ? Results.NotFound() : Results.Ok(order);
        });
    }

    /// <summary>Reads the customer identifier from the validated JWT subject claim.</summary>
    private static bool TryGetUserId(ClaimsPrincipal principal, out Guid userId) =>
        Guid.TryParse(principal.FindFirst("sub")?.Value, out userId);
}
