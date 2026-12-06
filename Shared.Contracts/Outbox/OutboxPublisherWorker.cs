using System.Text;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Shared.Contracts.Outbox;

/// <summary>Polls the service database and publishes unprocessed outbox rows to Kafka.</summary>
public class OutboxPublisherWorker<TDbContext> : BackgroundService
    where TDbContext : DbContext
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IProducer<string, string> _producer;
    private readonly ILogger<OutboxPublisherWorker<TDbContext>> _logger;

    /// <summary>Creates a worker using the service's database scope and Kafka producer.</summary>
    public OutboxPublisherWorker(
        IServiceScopeFactory scopeFactory,
        IProducer<string, string> producer,
        ILogger<OutboxPublisherWorker<TDbContext>> logger)
    {
        _scopeFactory = scopeFactory;
        _producer = producer;
        _logger = logger;
    }

    /// <summary>Publishes pending rows, then marks each successfully published row as processed.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<TDbContext>();

                var messages = await db.Set<OutboxMessage>()
                    .Where(m => m.ProcessedOnUtc == null)
                    .OrderBy(m => m.OccurredOnUtc)
                    .Take(20)
                    .ToListAsync(stoppingToken);

                foreach (var msg in messages)
                {
                    var kafkaMessage = new Message<string, string>
                    {
                        Key = msg.Key,
                        Value = msg.Payload,
                        Headers = new Headers
                        {
                            { "event-type", Encoding.UTF8.GetBytes(msg.EventType) }
                        }
                    };

                    await _producer.ProduceAsync(msg.Topic, kafkaMessage, stoppingToken);

                    msg.ProcessedOnUtc = DateTime.UtcNow;
                    msg.Error = null;
                }

                if (messages.Count > 0)
                {
                    await db.SaveChangesAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error publishing outbox messages.");
            }

            await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
        }
    }
}
