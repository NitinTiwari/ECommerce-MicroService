using System.Text.Json;

namespace ECommerceDashboard.Tests;

[TestClass]
public sealed class DashboardConfigurationTests
{
    [TestMethod]
    public void KafkaConfiguration_ProvidesBootstrapServerAndUniqueTopics()
    {
        using var settings = JsonDocument.Parse(File.ReadAllText(
            Path.Combine(AppContext.BaseDirectory, "DashboardSettings.json")));
        var kafka = settings.RootElement.GetProperty("Kafka");
        var bootstrapServers = kafka.GetProperty("BootstrapServers").GetString();
        var topics = kafka.GetProperty("Topics").EnumerateArray().Select(topic => topic.GetString()).ToArray();

        Assert.IsFalse(string.IsNullOrWhiteSpace(bootstrapServers));
        Assert.IsTrue(topics.Length > 0);
        Assert.IsTrue(topics.All(topic => !string.IsNullOrWhiteSpace(topic)));
        Assert.AreEqual(topics.Length, topics.Distinct(StringComparer.Ordinal).Count());
        CollectionAssert.Contains(topics, "user-events");
        CollectionAssert.Contains(topics, "order-events");
        CollectionAssert.Contains(topics, "payment-events");
    }

    [TestMethod]
    public void DashboardHasItsStaticEntryPoint()
    {
        Assert.IsTrue(File.Exists(Path.Combine(AppContext.BaseDirectory, "wwwroot", "index.html")));
    }
}
