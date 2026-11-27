using EdgeAgent.FileDrop;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EdgeAgent.Tests;

/// <summary>The same registration Program.cs uses, fed settings in memory: a bad setting must stop startup.</summary>
public sealed class FileDropSetupTests : IDisposable
{
    private readonly DirectoryInfo _pos = Directory.CreateTempSubdirectory("storebridge-pos-");
    private readonly DirectoryInfo _sensors = Directory.CreateTempSubdirectory("storebridge-sensors-");
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-state-");

    public void Dispose()
    {
        _pos.Delete(recursive: true);
        _sensors.Delete(recursive: true);
        _state.Delete(recursive: true);
    }

    /// <param name="overrides">Keys under <c>EdgeAgent:</c>, e.g. <c>PosDrop:DropFolder</c>.</param>
    private ServiceProvider Build(params (string Key, string? Value)[] overrides)
    {
        var settings = new Dictionary<string, string?>
        {
            ["EdgeAgent:StoreId"] = "STORE-001",
            ["EdgeAgent:StoreTimeZone"] = "Europe/London",
            ["EdgeAgent:StateFolder"] = _state.FullName,
            ["EdgeAgent:PosDrop:DropFolder"] = _pos.FullName,
            ["EdgeAgent:CoolerDrop:DropFolder"] = _sensors.FullName,
        };
        foreach (var (key, value) in overrides) settings[$"EdgeAgent:{key}"] = value;

        var config = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        return new ServiceCollection()
            .AddLogging()
            .AddSingleton(TimeProvider.System)
            .AddEdgeAgent(config)
            .BuildServiceProvider();
    }

    [Fact]
    public void Valid_settings_build_both_connectors_and_each_can_poll()
    {
        using var services = Build();

        var connectors = services.GetServices<IConnector>().ToList();

        Assert.Equal(["POS", "Cooler"], connectors.Select(c => c.Name));
        Assert.All(connectors, c => Assert.True(c.PollAsync(CancellationToken.None).IsCompletedSuccessfully));
    }

    [Fact]
    public void A_feed_switched_off_is_not_registered_and_needs_no_folder()
    {
        using var services = Build(("CoolerDrop:Enabled", "false"), ("CoolerDrop:DropFolder", "/nonexistent"));

        Assert.Equal(["POS"], services.GetServices<IConnector>().Select(c => c.Name));
    }

    [Theory]
    [InlineData("StoreTimeZone", "Mars/Olympus_Mons", "StoreTimeZone is not a time zone")]
    [InlineData("StoreId", "", "StoreId")]
    [InlineData("StateFolder", "", "StateFolder")]
    [InlineData("PosDrop:DropFolder", "/nonexistent/drop", "EdgeAgent:PosDrop: DropFolder does not exist")]
    [InlineData("CoolerDrop:DropFolder", "/nonexistent/drop", "EdgeAgent:CoolerDrop: DropFolder does not exist")]
    [InlineData("PosDrop:UnterminatedAfterSeconds", "5", "UnterminatedAfterSeconds must be at least SettleSeconds")]
    [InlineData("CoolerDrop:MaxFileBytes", "0", "MaxFileBytes")]
    public void A_bad_setting_stops_startup_with_a_clear_message(string key, string value, string message)
    {
        using var services = Build((key, value));

        // Building the connectors reads their settings, which is what the host does at startup.
        var error = Assert.Throws<OptionsValidationException>(() => services.GetServices<IConnector>().ToList());
        Assert.Contains(message, error.Message, StringComparison.Ordinal);
    }
}
