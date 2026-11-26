using EdgeAgent.FileDrop;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EdgeAgent.Tests;

/// <summary>The same registration Program.cs uses, fed settings in memory: a bad setting must stop startup.</summary>
public sealed class PosDropOptionsTests : IDisposable
{
    private readonly DirectoryInfo _drop = Directory.CreateTempSubdirectory("storebridge-drop-");
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-state-");

    public void Dispose()
    {
        _drop.Delete(recursive: true);
        _state.Delete(recursive: true);
    }

    private ServiceProvider Build(params (string Key, string? Value)[] overrides)
    {
        var settings = new Dictionary<string, string?>
        {
            ["EdgeAgent:PosDrop:StoreId"] = "STORE-001",
            ["EdgeAgent:PosDrop:StoreTimeZone"] = "Europe/London",
            ["EdgeAgent:PosDrop:DropFolder"] = _drop.FullName,
            ["EdgeAgent:PosDrop:StateFolder"] = _state.FullName,
        };
        foreach (var (key, value) in overrides) settings[$"EdgeAgent:PosDrop:{key}"] = value;

        var config = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        return new ServiceCollection()
            .AddLogging()
            .AddSingleton(TimeProvider.System)
            .AddPosFileDrop(config)
            .BuildServiceProvider();
    }

    [Fact]
    public void Valid_settings_build_a_working_connector()
    {
        using var services = Build();

        Assert.NotNull(services.GetRequiredService<PosFileDropConnector>().Poll());
    }

    [Theory]
    [InlineData("StoreTimeZone", "Mars/Olympus_Mons", "StoreTimeZone is not a time zone")]
    [InlineData("DropFolder", "/nonexistent/drop", "DropFolder does not exist")]
    [InlineData("UnterminatedAfterSeconds", "5", "UnterminatedAfterSeconds must be at least SettleSeconds")]
    [InlineData("StoreId", "", "StoreId")]
    [InlineData("MaxFileBytes", "0", "MaxFileBytes")]
    public void A_bad_setting_stops_startup_with_a_clear_message(string key, string value, string message)
    {
        using var services = Build((key, value));

        var error = Assert.Throws<OptionsValidationException>(
            () => services.GetRequiredService<IOptions<PosDropOptions>>().Value);
        Assert.Contains(message, error.Message, StringComparison.Ordinal);
    }
}
