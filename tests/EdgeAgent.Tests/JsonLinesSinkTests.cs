using System.Text.Json;
using EdgeAgent.Csv;
using EdgeAgent.FileDrop;
using EdgeAgent.Pos;

namespace EdgeAgent.Tests;

public sealed class JsonLinesSinkTests : IDisposable
{
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-state-");

    public void Dispose() => _state.Delete(recursive: true);

    private static PosLine Line(string invoice) => new(
        $"key-{invoice}", "STORE-001", invoice, "4087", "TOMATOES", 1, 3.27m,
        new DateTimeOffset(2026, 11, 23, 7, 3, 0, TimeSpan.Zero), null, "United Kingdom", "pos_0730.csv", 1);

    private static readonly QuarantinedRow Bad =
        CsvFile.Quarantine("STORE-001", "pos_0730.csv", 2, "00132700009,4087,TOMATOES,two", "'Quantity' value 'two' is not a whole number");

    private string[] Read(string file) => File.ReadAllLines(Path.Combine(_state.FullName, file));

    [Fact]
    public void Stores_lines_and_quarantined_rows_with_their_keys_durably()
    {
        using (var sink = new JsonLinesSink<PosLine>(_state.FullName, FileDropSetup.PosLinesFile, FileDropSetup.PosQuarantineFile))
        {
            sink.Store(new SourceRead<PosLine>("/drop/pos_0730.csv", [Line("A1"), Line("A2")], [Bad], ResolvedCutOffRow: null));
        }

        var lines = Read(FileDropSetup.PosLinesFile);
        Assert.Equal(2, lines.Length);
        Assert.Equal("key-A2", JsonDocument.Parse(lines[1]).RootElement.GetProperty("IdempotencyKey").GetString());

        var q = JsonDocument.Parse(Assert.Single(Read(FileDropSetup.PosQuarantineFile))).RootElement;
        Assert.Equal("quarantined", q.GetProperty("Event").GetString());
        Assert.Equal("pos_0730.csv", q.GetProperty("Source").GetString()); // the file name, not the agent's path
        Assert.Equal(Bad.Key, q.GetProperty("Key").GetString());
        Assert.Equal(Bad.Content, q.GetProperty("Content").GetString());
    }

    [Fact]
    public void A_resolved_cut_off_row_is_written_as_its_own_event()
    {
        using (var sink = new JsonLinesSink<PosLine>(_state.FullName, FileDropSetup.PosLinesFile, FileDropSetup.PosQuarantineFile))
        {
            sink.Store(new SourceRead<PosLine>("/drop/pos_0730.csv", [Line("A1")], [], ResolvedCutOffRow: 2));
        }

        var e = JsonDocument.Parse(Assert.Single(Read(FileDropSetup.PosQuarantineFile))).RootElement;
        Assert.Equal("resolved", e.GetProperty("Event").GetString());
        Assert.Equal(2, e.GetProperty("Row").GetInt32());
        Assert.Equal(FileDropConnector.UnterminatedReason, e.GetProperty("Reason").GetString());
    }

    [Fact]
    public void A_restart_appends_instead_of_overwriting()
    {
        for (var run = 1; run <= 2; run++)
        {
            using var sink = new JsonLinesSink<PosLine>(_state.FullName, FileDropSetup.PosLinesFile, FileDropSetup.PosQuarantineFile);
            sink.Store(new SourceRead<PosLine>("/drop/pos_0730.csv", [Line($"A{run}")], [], ResolvedCutOffRow: null));
        }

        Assert.Equal(2, Read(FileDropSetup.PosLinesFile).Length);
    }
}
