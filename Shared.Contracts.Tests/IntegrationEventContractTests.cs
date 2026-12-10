using System.Text.Json;
using Shared.Contracts;
using Shared.Contracts.Outbox;

namespace Shared.Contracts.Tests;

[TestClass]
public sealed class IntegrationEventContractTests
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    [TestMethod]
    public void OrderCreatedEvent_RoundTripsAllFields()
    {
        var expected = new OrderCreatedEvent(
            Guid.NewGuid(), DateTime.UtcNow, Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), 3, Guid.NewGuid());

        var json = JsonSerializer.Serialize(expected, JsonOptions);
        var actual = JsonSerializer.Deserialize<OrderCreatedEvent>(json, JsonOptions);

        Assert.IsNotNull(actual);
        Assert.AreEqual(expected, actual);
        Assert.AreEqual(expected.EventId, ((IIntegrationEvent)actual).EventId);
        Assert.AreEqual(expected.OccurredOnUtc, ((IIntegrationEvent)actual).OccurredOnUtc);
    }

    [TestMethod]
    public void PaymentRequestedEvent_PreservesAmountAndOptionalMethod()
    {
        var expected = new PaymentRequestedEvent(
            Guid.NewGuid(), DateTime.UtcNow, Guid.NewGuid(), Guid.NewGuid(), null, 123.45m);

        var actual = JsonSerializer.Deserialize<PaymentRequestedEvent>(
            JsonSerializer.Serialize(expected, JsonOptions), JsonOptions);

        Assert.AreEqual(expected, actual);
        Assert.IsNull(actual!.PaymentMethodId);
        Assert.AreEqual(123.45m, actual.Amount);
    }

    [TestMethod]
    public void OutboxMessage_DefaultsToPendingAndCarriesEventEnvelope()
    {
        var message = new OutboxMessage
        {
            Id = Guid.NewGuid(), Topic = "payment-events", Key = "order-1",
            EventType = nameof(PaymentSucceededEvent), Payload = "{}", OccurredOnUtc = DateTime.UtcNow
        };

        Assert.IsNull(message.ProcessedOnUtc);
        Assert.IsNull(message.Error);
        Assert.AreEqual("payment-events", message.Topic);
        Assert.AreEqual(nameof(PaymentSucceededEvent), message.EventType);
    }
}
