using System.Text;
using Confluent.Kafka;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.EntityFrameworkCore;
using Microsoft.IdentityModel.Tokens;
using OrderService.Consumers;
using OrderService.Data;
using OrderService.Endpoints;
using Shared.Contracts.Outbox;

// Register authenticated order APIs, event workers, and service-owned storage.
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddOpenApi();

var connectionString = builder.Configuration.GetConnectionString("DefaultConnection")
    ?? throw new InvalidOperationException("ConnectionStrings:DefaultConnection is required.");
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"]
    ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");
var signingKey = builder.Configuration["Jwt:SigningKey"]
    ?? throw new InvalidOperationException("Set Jwt:SigningKey using .NET user-secrets.");
if (Encoding.UTF8.GetByteCount(signingKey) < 32)
    throw new InvalidOperationException("Jwt:SigningKey must be at least 32 bytes.");

builder.Services.AddDbContext<OrderDbContext>(options => options.UseSqlServer(connectionString));
builder.Services.AddSingleton<IProducer<string, string>>(_ => new ProducerBuilder<string, string>(new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true
}).Build());
builder.Services.AddHostedService<OutboxPublisherWorker<OrderDbContext>>();
builder.Services.AddHostedService<InventoryReplyConsumer>();
builder.Services.AddHostedService<PaymentEventConsumer>();
builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme).AddJwtBearer(options =>
{
    options.MapInboundClaims = false;
    options.TokenValidationParameters = new TokenValidationParameters
    {
        ValidateIssuer = true,
        ValidIssuer = builder.Configuration["Jwt:Issuer"],
        ValidateAudience = true,
        ValidAudience = builder.Configuration["Jwt:Audience"],
        ValidateIssuerSigningKey = true,
        IssuerSigningKey = new SymmetricSecurityKey(Encoding.UTF8.GetBytes(signingKey)),
        ValidateLifetime = true,
        ClockSkew = TimeSpan.FromSeconds(30)
    };
});
builder.Services.AddAuthorization();

var app = builder.Build();

await using (var scope = app.Services.CreateAsyncScope())
{
    var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
    await db.Database.EnsureCreatedAsync();
    await db.Database.ExecuteSqlRawAsync("""
        IF COL_LENGTH('dbo.Orders', 'PaymentMethodId') IS NULL ALTER TABLE dbo.Orders ADD PaymentMethodId uniqueidentifier NULL;
        IF COL_LENGTH('dbo.Orders', 'PaymentId') IS NULL ALTER TABLE dbo.Orders ADD PaymentId uniqueidentifier NULL;
        IF COL_LENGTH('dbo.Orders', 'TotalAmount') IS NULL ALTER TABLE dbo.Orders ADD TotalAmount decimal(18,2) NOT NULL CONSTRAINT DF_Orders_TotalAmount DEFAULT (0);
        IF COL_LENGTH('dbo.Orders', 'RefundedAmount') IS NULL ALTER TABLE dbo.Orders ADD RefundedAmount decimal(18,2) NOT NULL CONSTRAINT DF_Orders_RefundedAmount DEFAULT (0);
        IF COL_LENGTH('dbo.Orders', 'PaymentStatus') IS NULL ALTER TABLE dbo.Orders ADD PaymentStatus nvarchar(30) NOT NULL CONSTRAINT DF_Orders_PaymentStatus DEFAULT ('AwaitingInventory');
        """);
}

if (app.Environment.IsDevelopment()) app.MapOpenApi();
app.UseAuthentication();
app.UseAuthorization();
app.MapGet("/health", () => Results.Ok(new { status = "healthy" }));
app.MapOrderEndpoints();
if (app.Environment.IsDevelopment()) app.MapInventoryReplyDeadLetterEndpoints();
app.Run();
