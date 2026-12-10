using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Payment.Data;
using Payment.Endpoints;
using Payment.Models;

namespace Payment.Tests;

[TestClass]
public sealed class PaymentEndpointTests
{
    [TestMethod]
    public async Task GetWallet_CreatesWalletAndDefaultWalletPaymentMethod()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var userId = Guid.NewGuid();
        client.DefaultRequestHeaders.Add("X-User-Id", userId.ToString());

        var response = await client.GetAsync("/api/wallet");

        Assert.AreEqual(HttpStatusCode.OK, response.StatusCode);
        await using var scope = app.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentDbContext>();
        var wallet = await db.WalletAccounts.SingleAsync();
        Assert.AreEqual(userId, wallet.UserId);
        Assert.AreEqual(0m, wallet.Balance);
        var method = await db.PaymentMethods.SingleAsync();
        Assert.AreEqual(wallet.Id, method.WalletAccountId);
        Assert.AreEqual("Wallet", method.Type);
        Assert.IsTrue(method.IsDefault);
    }

    [TestMethod]
    public async Task GetWallet_ReturnsUnauthorizedWhenSubjectClaimIsMissing()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();

        var response = await client.GetAsync("/api/wallet");

        Assert.AreEqual(HttpStatusCode.Unauthorized, response.StatusCode);
        await using var scope = app.Services.CreateAsyncScope();
        Assert.AreEqual(0, await scope.ServiceProvider.GetRequiredService<PaymentDbContext>()
            .WalletAccounts.CountAsync());
    }

    [TestMethod]
    public async Task TopUp_IsIdempotentForRepeatedKey()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        client.DefaultRequestHeaders.Add("X-User-Id", Guid.NewGuid().ToString());
        client.DefaultRequestHeaders.Add("Idempotency-Key", "test-top-up-1");

        var firstResponse = await client.PostAsJsonAsync("/api/wallet/top-up", new { amount = 25.50m });
        var secondResponse = await client.PostAsJsonAsync("/api/wallet/top-up", new { amount = 25.50m });

        Assert.AreEqual(HttpStatusCode.OK, firstResponse.StatusCode);
        Assert.AreEqual(HttpStatusCode.OK, secondResponse.StatusCode);
        using var firstBody = System.Text.Json.JsonDocument.Parse(await firstResponse.Content.ReadAsStringAsync());
        using var secondBody = System.Text.Json.JsonDocument.Parse(await secondResponse.Content.ReadAsStringAsync());
        Assert.AreEqual(25.50m, firstBody.RootElement.GetProperty("balance").GetDecimal());
        Assert.IsTrue(secondBody.RootElement.GetProperty("alreadyApplied").GetBoolean());

        await using var scope = app.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentDbContext>();
        Assert.AreEqual(25.50m, (await db.WalletAccounts.SingleAsync()).Balance);
        Assert.AreEqual(1, await db.WalletLedgerEntries.CountAsync());
    }

    private static async Task<WebApplication> CreateAppAsync()
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            EnvironmentName = "Development"
        });
        var databaseName = Guid.NewGuid().ToString();
        builder.WebHost.UseTestServer();
        builder.Services.AddDbContext<PaymentDbContext>(options => options
            .UseInMemoryDatabase(databaseName)
            .ConfigureWarnings(warnings => warnings.Ignore(InMemoryEventId.TransactionIgnoredWarning)));
        builder.Services.AddAuthentication("Test")
            .AddScheme<AuthenticationSchemeOptions, HeaderAuthHandler>("Test", _ => { });
        builder.Services.AddAuthorization();
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapPaymentEndpoints();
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
