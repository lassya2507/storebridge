namespace EdgeAgent.Pos;

/// <summary>
/// Which column of a store's POS export holds each field. The defaults are the UCI Online
/// Retail II export shape, which the simulator copies. A till that names a column differently
/// is fixed in configuration, not code.
/// Python equivalent: a dict of field name to column name, loaded from settings.
/// </summary>
/// <remarks>
/// Every column named here must exist in the file, or the file is rejected: a renamed column
/// must never quietly become empty values. Set an optional column to an empty string to say
/// this store's export does not have it.
/// </remarks>
public sealed class PosColumnMap
{
    public string Invoice { get; set; } = "Invoice";
    public string Sku { get; set; } = "StockCode";
    public string Quantity { get; set; } = "Quantity";
    public string OccurredAt { get; set; } = "InvoiceDate";
    public string UnitPrice { get; set; } = "Price";

    // Optional: real exports leave these blank on valid rows (no loyalty card, no description).
    public string Description { get; set; } = "Description";
    public string CustomerId { get; set; } = "Customer ID";
    public string Country { get; set; } = "Country";
}
