using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using OrderService.Data;
using OrderService.Endpoints;
using OrderService.Models;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace OrderService.Tests;

[TestClass]
public sealed class OrderEndpointTests
{
    [TestMethod]
    public async Task CreateOrder_StoresPendingOrderAndOutboxEventForAuthenticatedCustomer()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var userId = Guid.NewGuid();
        client.DefaultRequestHeaders.Add("X-User-Id", userId.ToString());
        var response = await client.PostAsJsonAsync("/api/orders", new
        {
            productId = Guid.NewGuid(), quantity = 2, paymentMethodId = (Guid?)null
        });

        Assert.AreEqual(HttpStatusCode.Accepted, response.StatusCode);
        await using var scope = app.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
        var order = await db.Orders.SingleAsync();
        Assert.AreEqual(userId, order.UserId);
        Assert.AreEqual(OrderStatus.Pending, order.Status);
        var outbox = await db.OutboxMessages.SingleAsync();
        Assert.AreEqual(nameof(OrderCreatedEvent), outbox.EventType);
        Assert.AreEqual(order.Id.ToString(), outbox.Key);
    }

    [TestMethod]
    public async Task CreateOrder_RejectsZeroQuantityWithoutPersistingOrder()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        client.DefaultRequestHeaders.Add("X-User-Id", Guid.NewGuid().ToString());
        var response = await client.PostAsJsonAsync("/api/orders", new
        {
            productId = Guid.NewGuid(), quantity = 0, paymentMethodId = (Guid?)null
        });

        Assert.AreEqual(HttpStatusCode.BadRequest, response.StatusCode);
        await using var scope = app.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
        Assert.AreEqual(0, await db.Orders.CountAsync());
        Assert.AreEqual(0, await db.OutboxMessages.CountAsync());
    }

    [TestMethod]
    public async Task GetOrder_DoesNotExposeAnotherCustomersOrder()
    {
        await using var app = await CreateAppAsync();
        var order = new Order
        {
            Id = Guid.NewGuid(), UserId = Guid.NewGuid(), ProductId = Guid.NewGuid(), Quantity = 1
        };
        await using (var scope = app.Services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
            db.Orders.Add(order);
            await db.SaveChangesAsync();
        }

        using var client = app.GetTestClient();
        client.DefaultRequestHeaders.Add("X-User-Id", Guid.NewGuid().ToString());
        var response = await client.GetAsync($"/api/orders/{order.Id}");

        Assert.AreEqual(HttpStatusCode.NotFound, response.StatusCode);
    }

    [TestMethod]
    public async Task CreateOrder_RejectsAuthenticatedPrincipalWithoutSubjectClaim()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var response = await client.PostAsJsonAsync("/api/orders", new
        {
            productId = Guid.NewGuid(), quantity = 1, paymentMethodId = (Guid?)null
        });

        Assert.AreEqual(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    private static async Task<WebApplication> CreateAppAsync()
    {
        var builder = WebApplication.CreateBuilder();
        var databaseName = Guid.NewGuid().ToString();
        builder.WebHost.UseTestServer();
        builder.Services.AddDbContext<OrderDbContext>(options =>
            options.UseInMemoryDatabase(databaseName));
        builder.Services.AddAuthentication("Test")
            .AddScheme<AuthenticationSchemeOptions, HeaderAuthHandler>("Test", _ => { });
        builder.Services.AddAuthorization();
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapOrderEndpoints();
        await app.StartAsync();
        return app;
    }

    private sealed class HeaderAuthHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            var claims = new List<Claim>();
            if (Request.Headers.TryGetValue("X-User-Id", out var userId))
                claims.Add(new Claim("sub", userId.ToString()));
            var identity = new ClaimsIdentity(claims, Scheme.Name);
            var ticket = new AuthenticationTicket(new ClaimsPrincipal(identity), Scheme.Name);
            return Task.FromResult(AuthenticateResult.Success(ticket));
        }
    }
}
