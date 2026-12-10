using System.Data;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Payment.Data;
using Payment.Endpoints;
using Payment.Models;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace Payment.Consumers;

/// <summary>Consumes order payment requests and atomically debits wallets or reports failures.</summary>
public sealed class PaymentRequestConsumer(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<PaymentRequestConsumer> logger) : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    /// <summary>Processes payment requests and commits offsets only after database work succeeds.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"],
            GroupId = "payment-service-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };
        var topic = configuration["Kafka:Topics:PaymentRequests"] ?? "payment-requests";
        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(topic);
        logger.LogInformation("PaymentService subscribed to {Topic}.", topic);

        while (!stoppingToken.IsCancellationRequested)
        {
            ConsumeResult<string, string> result;
            try
            {
                result = consumer.Consume(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(exception, "Payment request consumer failed while reading Kafka.");
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                continue;
            }

            try
            {
                var evt = JsonSerializer.Deserialize<PaymentRequestedEvent>(result.Message.Value, JsonOptions)
                    ?? throw new InvalidDataException("Payment request payload was empty.");
                await ProcessAsync(evt, stoppingToken);
                consumer.Commit(result);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogError(exception, "Payment request {Offset} failed; retrying the same Kafka offset.", result.TopicPartitionOffset);
                consumer.Seek(result.TopicPartitionOffset);
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }
        }
    }

    /// <summary>Debits one wallet and stores its result, ledger entry, and reply event atomically.</summary>
    private async Task ProcessAsync(PaymentRequestedEvent evt, CancellationToken ct)
    {
        if (evt.EventId == Guid.Empty || evt.OrderId == Guid.Empty || evt.UserId == Guid.Empty)
            throw new InvalidDataException("Payment request is missing a required identifier.");

        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentDbContext>();
        await PaymentEndpoints.ExecuteInTransactionAsync(db, System.Data.IsolationLevel.Serializable, ct, async retryCt =>
        {
        if (await db.ProcessedEvents.AnyAsync(item => item.EventId == evt.EventId, retryCt))
        {
            return true;
        }

        var existingPayment = await db.Payments.FirstOrDefaultAsync(payment => payment.OrderId == evt.OrderId, retryCt);
        if (existingPayment is not null)
        {
            db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId, ProcessedOnUtc = DateTime.UtcNow });
            await db.SaveChangesAsync(retryCt);
            return true;
        }

        var wallet = await PaymentEndpoints.GetOrCreateWalletAsync(db, evt.UserId, retryCt);
        await db.SaveChangesAsync(retryCt);
        var method = evt.PaymentMethodId is Guid methodId
            ? await db.PaymentMethods.FirstOrDefaultAsync(
                candidate => candidate.Id == methodId && candidate.UserId == evt.UserId && candidate.IsActive, retryCt)
            : await db.PaymentMethods.FirstOrDefaultAsync(
                candidate => candidate.UserId == evt.UserId && candidate.Type == "Wallet" && candidate.IsActive, retryCt);

        var payment = new PaymentRecord
        {
            Id = Guid.NewGuid(),
            OrderId = evt.OrderId,
            UserId = evt.UserId,
            WalletAccountId = wallet.Id,
            PaymentMethodId = method?.Id,
            Amount = evt.Amount,
            Currency = wallet.Currency,
            CreatedAtUtc = DateTime.UtcNow,
            CompletedAtUtc = DateTime.UtcNow
        };

        if (evt.Amount <= 0 || decimal.Round(evt.Amount, 2) != evt.Amount)
        {
            payment.Status = PaymentStatus.Failed;
            payment.FailureReason = "Order amount is invalid.";
        }
        else if (method is null || method.Type != "Wallet")
        {
            payment.Status = PaymentStatus.Failed;
            payment.FailureReason = "The selected payment method is not an active wallet.";
        }
        else if (wallet.Balance < evt.Amount)
        {
            payment.Status = PaymentStatus.Failed;
            payment.FailureReason = "Insufficient wallet balance.";
        }
        else
        {
            wallet.Balance -= evt.Amount;
            wallet.UpdatedAtUtc = DateTime.UtcNow;
            payment.Status = PaymentStatus.Succeeded;
            db.WalletLedgerEntries.Add(new WalletLedgerEntry
            {
                Id = Guid.NewGuid(),
                WalletAccountId = wallet.Id,
                PaymentId = payment.Id,
                Type = "Debit",
                Amount = evt.Amount,
                BalanceAfter = wallet.Balance,
                IdempotencyKey = $"payment:{evt.OrderId}"
            });
        }

        db.Payments.Add(payment);
        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId, ProcessedOnUtc = DateTime.UtcNow });
        if (payment.Status == PaymentStatus.Succeeded)
        {
            var succeeded = new PaymentSucceededEvent(
                Guid.NewGuid(), DateTime.UtcNow, payment.Id, payment.OrderId, payment.UserId, payment.Amount);
            db.OutboxMessages.Add(PaymentEndpoints.CreateOutbox(
                "payment-events", payment.OrderId, nameof(PaymentSucceededEvent), succeeded, succeeded.EventId));
        }
        else
        {
            var failed = new PaymentFailedEvent(
                Guid.NewGuid(), DateTime.UtcNow, payment.Id, payment.OrderId, payment.UserId,
                payment.Amount, payment.FailureReason ?? "Payment failed.");
            db.OutboxMessages.Add(PaymentEndpoints.CreateOutbox(
                "payment-events", payment.OrderId, nameof(PaymentFailedEvent), failed, failed.EventId));
        }

        await db.SaveChangesAsync(retryCt);
        return true;
        });
    }
}
