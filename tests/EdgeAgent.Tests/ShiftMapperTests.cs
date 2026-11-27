using System.Text.Json;
using System.Text.Json.Nodes;
using EdgeAgent.Scheduling;

namespace EdgeAgent.Tests;

public sealed class ShiftMapperTests
{
    private static readonly string Good = FakeSchedulingApi.Shift(7, "2026-11-23T09:12:00Z");

    private static (string? Reason, Shift? Shift) Map(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var reason = ShiftMapper.TryMap(doc.RootElement, "STORE-001", out var shift);
        return (reason, shift);
    }

    private static string With(string field, JsonNode? value)
    {
        var node = JsonNode.Parse(Good)!.AsObject();
        if (value is null) node.Remove(field);
        else node[field] = value;
        return node.ToJsonString();
    }

    [Fact]
    public void A_good_shift_maps_with_its_times_in_UTC()
    {
        var (reason, shift) = Map(With("starts_at", "2026-11-23T15:00:00+01:00"));

        Assert.Null(reason);
        Assert.Equal(new DateTimeOffset(2026, 11, 23, 14, 0, 0, TimeSpan.Zero), shift!.StartsAtUtc);
        Assert.Equal(TimeSpan.Zero, shift.StartsAtUtc.Offset);
        Assert.Equal(("SH-007", "EMP-007", "cashier", "scheduled"), (shift.ShiftId, shift.EmployeeId, shift.Role, shift.Status));
    }

    [Fact]
    public void The_key_is_the_same_for_the_same_version_and_new_for_a_change()
    {
        var key = Map(Good).Shift!.IdempotencyKey;

        Assert.Equal(key, Map(Good).Shift!.IdempotencyKey);
        Assert.NotEqual(key, Map(With("status", "cancelled")).Shift!.IdempotencyKey);
        Assert.NotEqual(key, Map(With("employee_id", "EMP-008")).Shift!.IdempotencyKey);
        // The same moment written another way is the same version.
        Assert.Equal(key, Map(With("updated_at", "2026-11-23T09:12:00+00:00")).Shift!.IdempotencyKey);
    }

    public static TheoryData<string, string> BadShifts() => new()
    {
        { "42", "not a JSON object" },
        { With("store_id", "STORE-002"), "'store_id' is not this store" },
        { With("shift_id", null), "'shift_id' is missing" },
        { With("shift_id", 7), "'shift_id' is missing" }, // a number where text belongs
        { With("employee_id", " "), "'employee_id' is missing, blank" },
        { With("role", new string('x', 65)), "'role' is missing, blank or over 64" },
        { With("status", "maybe"), "'status' is not" },
        { With("starts_at", "2026-11-23T14:00:00"), "'starts_at' is not a time with a zone" },
        { With("ends_at", "tomorrow"), "'ends_at' is not a time with a zone" },
        { With("updated_at", null), "'updated_at' is not a time with a zone" },
        { With("ends_at", "2026-11-23T13:00:00+00:00"), "ends before it starts" },
        { With("ends_at", "2026-11-24T15:00:00+00:00"), "over 24 hours" },
    };

    [Theory]
    [MemberData(nameof(BadShifts))]
    public void A_shift_that_cannot_be_trusted_gives_a_reason(string json, string reason)
    {
        var (why, shift) = Map(json);

        Assert.Null(shift);
        Assert.Contains(reason, why, StringComparison.Ordinal);
    }
}
