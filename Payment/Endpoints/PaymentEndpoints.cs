using System.Data;
using System.Security.Claims;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Payment.Data;
using Payment.Models;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace Payment.Endpoints;

/// <summary>Maps authenticated wallet, payment-method, payment, and refund endpoints.</summary>
public static class PaymentEndpoints
{
    /// <summary>Registers payment routes and exposes simulated funding only in Development.</summary>
    public static void MapPaymentEndpoints(this WebApplication app)
    {
        var payments = app.MapGroup("/api/payments").RequireAuthorization();

        payments.MapGet("/methods", async (ClaimsPrincipal principal, PaymentDbContext db, CancellationToken ct) =>
        {
            if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
            await ExecuteInTransactionAsync(db, IsolationLevel.Serializable, ct, async retryCt =>
            {
                await GetOrCreateWalletAsync(db, userId, retryCt);
                await db.SaveChangesAsync(retryCt);
                return true;
            });
            var methods = await db.PaymentMethods.AsNoTracking()
                .Where(method => method.UserId == userId && method.IsActive)
                .ToListAsync(ct);
            return Results.Ok(methods);
        });

        payments.MapGet("", async (ClaimsPrincipal principal, PaymentDbContext db, CancellationToken ct) =>
        {
            if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
            var records = await db.Payments.AsNoTracking()
                .Where(payment => payment.UserId == userId)
                .OrderByDescending(payment => payment.CreatedAtUtc)
                .Take(100)
                .ToListAsync(ct);
            return Results.Ok(records);
        });

        payments.MapGet("/{id:guid}", async (Guid id, ClaimsPrincipal principal, PaymentDbContext db, CancellationToken ct) =>
        {
            if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
            var payment = await db.Payments.AsNoTracking()
                .FirstOrDefaultAsync(record => record.Id == id && record.UserId == userId, ct);
            if (payment is null) return Results.NotFound();
            var refunds = await db.Refunds.AsNoTracking()
                .Where(refund => refund.PaymentId == id && refund.UserId == userId)
                .OrderBy(refund => refund.CreatedAtUtc)
                .ToListAsync(ct);
            return Results.Ok(new { payment, refunds });
        });

        payments.MapPost("/{id:guid}/refund", async (
            Guid id,
            RefundRequest request,
            ClaimsPrincipal principal,
            PaymentDbContext db,
            CancellationToken ct) => await RefundAsync(id, request, principal, db, ct));

        app.MapGet("/api/wallet", async (ClaimsPrincipal principal, PaymentDbContext db, CancellationToken ct) =>
        {
            if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
            var wallet = await ExecuteInTransactionAsync(db, IsolationLevel.Serializable, ct, async retryCt =>
            {
                var createdWallet = await GetOrCreateWalletAsync(db, userId, retryCt);
                await db.SaveChangesAsync(retryCt);
                return createdWallet;
            });
            var entries = await db.WalletLedgerEntries.AsNoTracking()
                .Where(entry => entry.WalletAccountId == wallet.Id)
                .OrderByDescending(entry => entry.CreatedAtUtc)
                .Take(50)
                .ToListAsync(ct);
            return Results.Ok(new { wallet.Id, wallet.Balance, wallet.Currency, wallet.UpdatedAtUtc, entries });
        }).RequireAuthorization();

        if (app.Environment.IsDevelopment())
        {
            app.MapPost("/api/wallet/top-up", TopUpAsync).RequireAuthorization();
        }
    }

    /// <summary>Credits demo wallet funds once per idempotency key in Development.</summary>
    private static async Task<IResult> TopUpAsync(
        TopUpRequest request,
        HttpContext context,
        ClaimsPrincipal principal,
        PaymentDbContext db,
        CancellationToken ct)
    {
        if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
        var key = context.Request.Headers["Idempotency-Key"].ToString().Trim();
        if (key.Length is 0 or > 100)
            return Results.BadRequest(new { message = "Provide an Idempotency-Key header between 1 and 100 characters." });
        if (!IsValidCurrencyAmount(request.Amount) || request.Amount > 1_000_000)
            return Results.BadRequest(new { message = "Amount must be greater than zero, no more than 1,000,000, and have at most two decimal places." });

        return await ExecuteInTransactionAsync(db, IsolationLevel.Serializable, ct, async retryCt =>
        {
            var ledgerKey = $"topup:{userId}:{key}";
            var priorEntry = await db.WalletLedgerEntries.AsNoTracking()
                .FirstOrDefaultAsync(entry => entry.IdempotencyKey == ledgerKey, retryCt);
            var wallet = await GetOrCreateWalletAsync(db, userId, retryCt);
            if (priorEntry is not null)
            {
                if (priorEntry.Amount != request.Amount)
                    return Results.Conflict(new { message = "This idempotency key was already used for a different top-up amount." });
                return Results.Ok(new { wallet.Balance, wallet.Currency, alreadyApplied = true });
            }

            if (wallet.Balance > 9_999_999_999_999_999.99m - request.Amount)
                return Results.Conflict(new { message = "Wallet balance would exceed the supported limit." });

            wallet.Balance += request.Amount;
            wallet.UpdatedAtUtc = DateTime.UtcNow;
            db.WalletLedgerEntries.Add(new WalletLedgerEntry
            {
                Id = Guid.NewGuid(),
                WalletAccountId = wallet.Id,
                Type = "Credit",
                Amount = request.Amount,
                BalanceAfter = wallet.Balance,
                IdempotencyKey = ledgerKey
            });
            await db.SaveChangesAsync(retryCt);
            return Results.Ok(new { wallet.Balance, wallet.Currency, alreadyApplied = false });
        });
    }

    /// <summary>Applies an idempotent refund to the original customer's wallet.</summary>
    private static async Task<IResult> RefundAsync(
        Guid paymentId,
        RefundRequest request,
        ClaimsPrincipal principal,
        PaymentDbContext db,
        CancellationToken ct)
    {
        if (!TryGetUserId(principal, out var userId)) return Results.Unauthorized();
        if (!IsValidCurrencyAmount(request.Amount))
            return Results.BadRequest(new { message = "Refund amount must be greater than zero and have at most two decimal places." });
        if (string.IsNullOrWhiteSpace(request.IdempotencyKey) || request.IdempotencyKey.Trim().Length > 100)
            return Results.BadRequest(new { message = "A refund idempotency key of 1 to 100 characters is required." });

        return await ExecuteInTransactionAsync(db, IsolationLevel.Serializable, ct, async retryCt =>
        {
        var payment = await db.Payments.FirstOrDefaultAsync(
            record => record.Id == paymentId && record.UserId == userId, retryCt);
        if (payment is null) return Results.NotFound();

        var idempotencyKey = request.IdempotencyKey.Trim();
        var previousRefund = await db.Refunds.FirstOrDefaultAsync(
            refund => refund.PaymentId == paymentId && refund.IdempotencyKey == idempotencyKey, retryCt);
        if (previousRefund is not null)
        {
            if (previousRefund.Amount != request.Amount)
                return Results.Conflict(new { message = "This idempotency key was already used for a different refund amount." });
            return Results.Ok(new { refund = previousRefund, payment.Status, payment.RefundedAmount, alreadyApplied = true });
        }

        if (payment.Status is not (PaymentStatus.Succeeded or PaymentStatus.PartiallyRefunded) ||
            request.Amount > payment.Amount - payment.RefundedAmount)
        {
            return Results.Conflict(new { message = "Refund exceeds the remaining amount or payment is not refundable." });
        }

        var wallet = await db.WalletAccounts.FirstOrDefaultAsync(account => account.Id == payment.WalletAccountId, retryCt);
        if (wallet is null)
            throw new InvalidOperationException($"Wallet '{payment.WalletAccountId}' for payment '{payment.Id}' was not found.");

        if (wallet.Balance > 9_999_999_999_999_999.99m - request.Amount)
            return Results.Conflict(new { message = "Refund would exceed the supported wallet balance." });

        var refund = new PaymentRefund
        {
            Id = Guid.NewGuid(),
            PaymentId = payment.Id,
            UserId = userId,
            Amount = request.Amount,
            IdempotencyKey = idempotencyKey
        };
        wallet.Balance += request.Amount;
        wallet.UpdatedAtUtc = DateTime.UtcNow;
        payment.RefundedAmount += request.Amount;
        payment.Status = payment.RefundedAmount == payment.Amount
            ? PaymentStatus.Refunded
            : PaymentStatus.PartiallyRefunded;
        db.Refunds.Add(refund);
        db.WalletLedgerEntries.Add(new WalletLedgerEntry
        {
            Id = Guid.NewGuid(),
            WalletAccountId = wallet.Id,
            PaymentId = payment.Id,
            RefundId = refund.Id,
            Type = "Refund",
            Amount = request.Amount,
            BalanceAfter = wallet.Balance,
            IdempotencyKey = $"refund:{payment.Id}:{idempotencyKey}"
        });

        var evt = new PaymentRefundedEvent(
            Guid.NewGuid(), DateTime.UtcNow, payment.Id, payment.OrderId, userId,
            request.Amount, payment.RefundedAmount, payment.Amount, payment.Status.ToString());
        db.OutboxMessages.Add(CreateOutbox("payment-events", payment.OrderId, nameof(PaymentRefundedEvent), evt, evt.EventId));
        await db.SaveChangesAsync(retryCt);
        return Results.Ok(new { refund, payment.Status, payment.RefundedAmount, alreadyApplied = false });
        });
    }

    /// <summary>Creates a wallet and its wallet payment-method record when the customer first uses payments.</summary>
    internal static async Task<WalletAccount> GetOrCreateWalletAsync(
        PaymentDbContext db,
        Guid userId,
        CancellationToken ct)
    {
        var wallet = await db.WalletAccounts.FirstOrDefaultAsync(account => account.UserId == userId, ct);
        if (wallet is not null)
        {
            var methodExists = await db.PaymentMethods.AnyAsync(
                method => method.UserId == userId && method.Type == "Wallet", ct);
            if (!methodExists)
            {
                db.PaymentMethods.Add(CreateWalletMethod(wallet));
            }

            return wallet;
        }

        wallet = new WalletAccount { Id = Guid.NewGuid(), UserId = userId, Balance = 0 };
        db.WalletAccounts.Add(wallet);
        db.PaymentMethods.Add(CreateWalletMethod(wallet));
        return wallet;
    }

    /// <summary>Creates the non-sensitive saved method representing the customer's wallet.</summary>
    internal static PaymentMethod CreateWalletMethod(WalletAccount wallet) => new()
    {
        Id = Guid.NewGuid(),
        UserId = wallet.UserId,
        WalletAccountId = wallet.Id,
        Type = "Wallet",
        DisplayName = "Wallet balance",
        IsDefault = true,
        IsActive = true
    };

    /// <summary>Runs an explicit SQL transaction through EF's retry execution strategy.</summary>
    internal static async Task<TResult> ExecuteInTransactionAsync<TResult>(
        PaymentDbContext db,
        IsolationLevel isolationLevel,
        CancellationToken ct,
        Func<CancellationToken, Task<TResult>> operation)
    {
        var strategy = db.Database.CreateExecutionStrategy();
        return await strategy.ExecuteAsync(async () =>
        {
            db.ChangeTracker.Clear();
            await using var transaction = await db.Database.BeginTransactionAsync(isolationLevel, ct);
            var result = await operation(ct);
            await transaction.CommitAsync(ct);
            return result;
        });
    }

    /// <summary>Extracts the authenticated customer identifier from the JWT subject claim.</summary>
    internal static bool TryGetUserId(ClaimsPrincipal principal, out Guid userId) =>
        Guid.TryParse(principal.FindFirst("sub")?.Value, out userId);

    /// <summary>Checks currency precision and the configured demo-operation amount limit.</summary>
    private static bool IsValidCurrencyAmount(decimal amount) =>
        amount > 0 && amount <= 9_999_999_999_999_999.99m && decimal.Round(amount, 2) == amount;

    /// <summary>Creates an outbox message so payment state and its event are committed together.</summary>
    internal static OutboxMessage CreateOutbox<T>(string topic, Guid key, string eventType, T payload, Guid eventId) => new()
    {
        Id = eventId,
        Topic = topic,
        Key = key.ToString(),
        EventType = eventType,
        Payload = JsonSerializer.Serialize(payload),
        OccurredOnUtc = DateTime.UtcNow
    };
}

/// <summary>Contains the amount requested for a development wallet credit.</summary>
public sealed record TopUpRequest(decimal Amount);

/// <summary>Contains a partial or full refund amount and its retry-safe key.</summary>
public sealed record RefundRequest(decimal Amount, string IdempotencyKey);
