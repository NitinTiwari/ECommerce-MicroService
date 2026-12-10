using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Identity;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Shared.Contracts;
using Shared.Contracts.Outbox;
using UserService.Data;
using UserService.Endpoints;
using UserService.Models;

namespace UserService.Tests;

[TestClass]
public sealed class UserEndpointTests
{
    [TestMethod]
    public async Task CreateUser_NormalizesInputAndWritesUserCreatedOutboxEvent()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var response = await client.PostAsJsonAsync("/api/users", new
        {
            fullName = "  Ada Lovelace ", email = " ada@example.com "
        });

        Assert.AreEqual(HttpStatusCode.Created, response.StatusCode);
        await using var scope = app.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<UserDbContext>();
        var user = await db.Users.SingleAsync();
        Assert.AreEqual("Ada Lovelace", user.FullName);
        Assert.AreEqual("ada@example.com", user.Email);
        var outbox = await db.OutboxMessages.SingleAsync();
        Assert.AreEqual(nameof(UserCreatedEvent), outbox.EventType);
        Assert.AreEqual("user-events", outbox.Topic);
    }

    [TestMethod]
    public async Task CreateUser_RejectsInvalidEmailWithoutPersisting()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var response = await client.PostAsJsonAsync("/api/users", new
        {
            fullName = "Ada Lovelace", email = "not-an-email"
        });

        Assert.AreEqual(HttpStatusCode.BadRequest, response.StatusCode);
        await using var scope = app.Services.CreateAsyncScope();
        Assert.AreEqual(0, await scope.ServiceProvider.GetRequiredService<UserDbContext>().Users.CountAsync());
    }

    [TestMethod]
    public async Task SignupAndLogin_IssueTokenAndRejectWrongPassword()
    {
        await using var app = await CreateAppAsync();
        using var client = app.GetTestClient();
        var signup = await client.PostAsJsonAsync("/api/auth/signup", new
        {
            fullName = "Ada Lovelace", email = "ADA@example.com", password = "StrongPass123!"
        });

        Assert.AreEqual(HttpStatusCode.OK, signup.StatusCode);
        using var signupBody = System.Text.Json.JsonDocument.Parse(await signup.Content.ReadAsStringAsync());
        Assert.IsFalse(string.IsNullOrWhiteSpace(signupBody.RootElement.GetProperty("accessToken").GetString()));

        var login = await client.PostAsJsonAsync("/api/auth/login", new
        {
            email = "ada@example.com", password = "StrongPass123!"
        });
        Assert.AreEqual(HttpStatusCode.OK, login.StatusCode);

        var wrongPassword = await client.PostAsJsonAsync("/api/auth/login", new
        {
            email = "ada@example.com", password = "WrongPass123!"
        });
        Assert.AreEqual(HttpStatusCode.Unauthorized, wrongPassword.StatusCode);
    }

    private static async Task<WebApplication> CreateAppAsync()
    {
        var builder = WebApplication.CreateBuilder();
        var databaseName = Guid.NewGuid().ToString();
        builder.WebHost.UseTestServer();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Jwt:SigningKey"] = new string('K', 32),
            ["Jwt:Issuer"] = "UserService.Tests",
            ["Jwt:Audience"] = "ECommerce.Tests"
        });
        builder.Services.AddDbContext<UserDbContext>(options =>
            options.UseInMemoryDatabase(databaseName));
        builder.Services.AddScoped<IPasswordHasher<User>, PasswordHasher<User>>();
        var app = builder.Build();
        app.MapUserEndpoints();
        app.MapAuthEndpoints();
        await app.StartAsync();
        return app;
    }
}
