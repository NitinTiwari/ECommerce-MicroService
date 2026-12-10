using System.Net;
using System.Net.Http.Json;
using InventoryService.Data;
using InventoryService.Endpoints;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace InventoryService.Tests;

[TestClass]
public sealed class InventoryEndpointTests
{
    [TestMethod]
    public async Task CreateProduct_PersistsProductAndOutboxEvent()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var response = await client.PostAsJsonAsync("/api/inventory", new
        {
            name = "  Keyboard  ",
            unitPrice = 49.95m,
            initialStock = 12
        });

        Assert.AreEqual(HttpStatusCode.Created, response.StatusCode);
        var product = await response.Content.ReadFromJsonAsync<ProductResponse>();
        Assert.IsNotNull(product);
        Assert.AreEqual("Keyboard", product.Name);
        Assert.AreEqual(12, product.AvailableStock);

        await using var scope = app.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<InventoryDbContext>();
        Assert.AreEqual(1, await db.Products.CountAsync());
        var outbox = await db.OutboxMessages.SingleAsync();
        Assert.AreEqual(nameof(ProductCreatedEvent), outbox.EventType);
        Assert.AreEqual("inventory-events", outbox.Topic);
    }

    [TestMethod]
    public async Task CreateProduct_RejectsInvalidPriceWithoutWritingData()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var response = await client.PostAsJsonAsync("/api/inventory", new
        {
            name = "Keyboard",
            unitPrice = 0m,
            initialStock = 12
        });

        Assert.AreEqual(HttpStatusCode.BadRequest, response.StatusCode);
        await using var scope = app.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<InventoryDbContext>();
        Assert.AreEqual(0, await db.Products.CountAsync());
        Assert.AreEqual(0, await db.OutboxMessages.CountAsync());
    }

    [TestMethod]
    public async Task AddStock_RejectsNonPositiveQuantity()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var product = new InventoryService.Models.Product
        {
            Id = Guid.NewGuid(), Name = "Mouse", UnitPrice = 19.99m, AvailableStock = 2
        };
        await using (var scope = app.Services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<InventoryDbContext>();
            db.Products.Add(product);
            await db.SaveChangesAsync();
        }

        var response = await client.PostAsJsonAsync($"/api/inventory/{product.Id}/stock", new { quantity = 0 });

        Assert.AreEqual(HttpStatusCode.BadRequest, response.StatusCode);
        await using var verifyScope = app.Services.CreateAsyncScope();
        var persisted = await verifyScope.ServiceProvider.GetRequiredService<InventoryDbContext>()
            .Products.SingleAsync();
        Assert.AreEqual(2, persisted.AvailableStock);
    }

    private static async Task<WebApplication> CreateAppAsync()
    {
        var builder = WebApplication.CreateBuilder();
        var databaseName = Guid.NewGuid().ToString();
        builder.WebHost.UseTestServer();
        builder.Services.AddDbContext<InventoryDbContext>(options =>
            options.UseInMemoryDatabase(databaseName));
        var app = builder.Build();
        app.MapInventoryEndpoints();
        await app.StartAsync();
        return app;
    }

    private sealed record ProductResponse(Guid Id, string Name, decimal UnitPrice, int AvailableStock);
}
