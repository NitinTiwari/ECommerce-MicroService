using System.Text.Json;
using Confluent.Kafka;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();
app.MapGet("/health", () => Results.Ok(new { status = "healthy" }));

app.MapGet("/api/events/stream", async (HttpContext context, IConfiguration configuration, ILogger<Program> logger) =>
{
    var bootstrapServers = configuration["Kafka:BootstrapServers"]
        ?? throw new InvalidOperationException("Kafka:BootstrapServers is required.");
    var topics = configuration.GetSection("Kafka:Topics").Get<string[]>()
        ?? throw new InvalidOperationException("Kafka:Topics must contain at least one topic.");

    context.Response.Headers.CacheControl = "no-cache";
    context.Response.Headers["X-Accel-Buffering"] = "no";
    context.Response.ContentType = "text/event-stream";
    await context.Response.StartAsync(context.RequestAborted);

    var consumerConfig = new ConsumerConfig
    {
        BootstrapServers = bootstrapServers,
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
});

app.Run();
