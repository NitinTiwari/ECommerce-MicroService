using System.Text.Json;

namespace ApiGateway.Tests;

[TestClass]
public sealed class GatewayConfigurationTests
{
    private static JsonDocument LoadSettings() =>
        JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "GatewaySettings.json")));

    [TestMethod]
    public void AuthRoute_IsPublic_WhileServiceRoutesRequireAuthentication()
    {
        using var settings = LoadSettings();
        var routes = settings.RootElement.GetProperty("ReverseProxy").GetProperty("Routes");

        Assert.IsFalse(routes.GetProperty("auth-route").TryGetProperty("AuthorizationPolicy", out _));
        foreach (var routeName in new[]
        {
            "users-route", "orders-route", "inventory-route", "inventory-dlq-admin-route", "payment-route", "wallet-route"
        })
        {
            Assert.AreEqual("Authenticated", routes.GetProperty(routeName).GetProperty("AuthorizationPolicy").GetString());
        }
    }

    [TestMethod]
    public void EveryConfiguredRouteReferencesAClusterWithAnAbsoluteDestination()
    {
        using var settings = LoadSettings();
        var root = settings.RootElement;
        var routes = root.GetProperty("ReverseProxy").GetProperty("Routes");
        var clusters = root.GetProperty("ReverseProxy").GetProperty("Clusters");

        foreach (var route in routes.EnumerateObject())
        {
            var clusterId = route.Value.GetProperty("ClusterId").GetString();
            Assert.IsNotNull(clusterId);
            var destination = clusters.GetProperty(clusterId).GetProperty("Destinations")
                .EnumerateObject().Single().Value.GetProperty("Address").GetString();
            Assert.IsTrue(Uri.TryCreate(destination, UriKind.Absolute, out _), $"Invalid destination for {route.Name}.");
        }
    }
}
