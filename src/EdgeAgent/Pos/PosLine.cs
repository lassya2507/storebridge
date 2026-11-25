namespace EdgeAgent.Pos;

/// <summary>
/// One line of a till receipt in StoreBridge's own format: the same shape whichever POS
/// system exported it. Python equivalent: a <c>@dataclass(frozen=True)</c>.
/// </summary>
/// <param name="IdempotencyKey">Same sale, same key, however many times it is read or sent.</param>
/// <param name="SourceRow">Data row in the source file (1 = first row after the header).</param>
public sealed record PosLine(
    string IdempotencyKey,
    string StoreId,
    string Invoice,
    string Sku,
    string? Description,
    int Quantity,
    decimal UnitPrice,
    DateTimeOffset OccurredAtUtc,
    string? CustomerId,
    string? Country,
    string SourceFile,
    int SourceRow)
{
    /// <summary>A cancellation reverses a whole invoice; the export marks it with a leading C.</summary>
    public bool IsCancellation => Invoice.StartsWith('C');
}

/// <summary>A row we could not trust, kept with the reason instead of being dropped.</summary>
/// <param name="Content">The row as read, so store IT can see exactly what the till wrote.</param>
public sealed record QuarantinedRow(int Row, string Content, string Reason);

/// <summary>
/// The outcome of reading one file. Every data row ends up in exactly one of
/// <see cref="Lines"/> or <see cref="Quarantined"/>, unless the whole file is rejected.
/// </summary>
public sealed record PosParseResult(
    IReadOnlyList<PosLine> Lines,
    IReadOnlyList<QuarantinedRow> Quarantined,
    string? RejectedReason)
{
    public bool FileRejected => RejectedReason is not null;
}
