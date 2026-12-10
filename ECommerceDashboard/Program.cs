using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;

var builder = WebApplication.CreateBuilder(args);

// Create configured Kafka topics before the dashboard starts consuming them.
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"]
    ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");
var topics = builder.Configuration.GetSection("Kafka:Topics").Get<string[]>()
    ?? throw new InvalidOperationException("Kafka:Topics must contain at least one topic.");
var signingKey = builder.Configuration["Jwt:SigningKey"]
    ?? throw new InvalidOperationException("Set Jwt:SigningKey using .NET user-secrets.");
if (Encoding.UTF8.GetByteCount(signingKey) < 32)
    throw new InvalidOperationException("Jwt:SigningKey must be at least 32 bytes.");

builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
    .AddJwtBearer(options =>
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

await EnsureTopicsExistAsync(bootstrapServers, topics);

var app = builder.Build();

app.UseAuthentication();
app.UseAuthorization();
app.UseDefaultFiles();
app.UseStaticFiles();
app.MapGet("/health", () => Results.Ok(new { status = "healthy" }));

// Streams new Kafka messages to the browser using server-sent events.
app.MapGet("/api/events/stream", async (HttpContext context, IConfiguration configuration, ILogger<Program> logger) =>
{
    var streamBootstrapServers = configuration["Kafka:BootstrapServers"]
        ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");

    context.Response.Headers.CacheControl = "no-cache";
    context.Response.Headers["X-Accel-Buffering"] = "no";
    context.Response.ContentType = "text/event-stream";
    await context.Response.StartAsync(context.RequestAborted);

    var consumerConfig = new ConsumerConfig
    {
        BootstrapServers = streamBootstrapServers,
        GroupId = $"ecommerce-dashboard-{Guid.NewGuid():N}",
        AutoOffsetReset = AutoOffsetReset.Latest,
        EnableAutoCommit = false
    };

    using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
    consumer.Subscribe(topics);
    logger.LogInformation("Dashboard event stream subscribed to {Topics}", string.Join(", ", topics));

    try
    {
        while (!context.RequestAborted.IsCancellationRequested)
        {
            var message = consumer.Consume(TimeSpan.FromSeconds(1));
            if (message is null)
            {
                continue;
            }

            var eventTypeHeader = message.Message.Headers?.FirstOrDefault(header => header.Key == "event-type");
            var eventType = eventTypeHeader is null
                ? "Unknown"
                : System.Text.Encoding.UTF8.GetString(eventTypeHeader.GetValueBytes());
            var eventData = JsonSerializer.Serialize(new
            {
                receivedAtUtc = DateTime.UtcNow,
                topic = message.Topic,
                key = message.Message.Key,
                eventType,
                payload = message.Message.Value,
                partition = message.Partition.Value,
                offset = message.Offset.Value
            });

            await context.Response.WriteAsync($"data: {eventData}\n\n", context.RequestAborted);
            await context.Response.Body.FlushAsync(context.RequestAborted);
        }
    }
    catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
    {
    }
    catch (Exception exception) when (context.RequestAborted.IsCancellationRequested)
    {
        logger.LogDebug(exception, "Dashboard event stream closed by the client.");
    }
    finally
    {
        consumer.Close();
    }
}).RequireAuthorization();

app.Run();

/// <summary>Creates configured topics that do not already exist.</summary>
static async Task EnsureTopicsExistAsync(string bootstrapServers, string[] topics)
{
    if (topics.Length == 0)
        throw new InvalidOperationException("Kafka:Topics must contain at least one topic.");

    using var adminClient = new AdminClientBuilder(new AdminClientConfig
    {
        BootstrapServers = bootstrapServers
    }).Build();

    foreach (var topic in topics.Distinct(StringComparer.Ordinal))
    {
        var metadata = adminClient.GetMetadata(topic, TimeSpan.FromSeconds(5));
        var topicMetadata = metadata.Topics.SingleOrDefault(candidate => candidate.Topic == topic);

        if (topicMetadata is not null && !topicMetadata.Error.IsError)
            continue;

        try
        {
            await adminClient.CreateTopicsAsync(new[]
            {
                new TopicSpecification
                {
                    Name = topic,
                    NumPartitions = 1,
                    ReplicationFactor = 1
                }
            });
        }
        catch (CreateTopicsException exception) when (
            exception.Results.All(result =>
                result.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists))
        {
        }
    }
}
