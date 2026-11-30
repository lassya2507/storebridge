using Microsoft.AspNetCore.SignalR;

namespace CloudService.Dashboard;

/// <summary>
/// The live connection to a store's open pages (ADR 016, decision 4). It only ever says that a panel
/// changed, never what is in it: the page re-reads through the API and its store check. It has no
/// methods a page can call, and on connect it joins the group of the session's store, taken from the
/// cookie, never from anything the page sends. Python equivalent: a websocket endpoint that only sends.
/// </summary>
public sealed class StoreHub : Hub
{
    /// <summary>The one message: <c>changed("alerts")</c>.</summary>
    public const string Changed = "changed";

    public static string Group(string store) => $"store:{store}";

    public override async Task OnConnectedAsync()
    {
        // The hub requires a session (DashboardApp), so a connection without a store cannot get here.
        var store = Context.User is { } user ? DashboardApp.StoreOf(user) : null;
        if (store is null)
        {
            Context.Abort();
            return;
        }
        await Groups.AddToGroupAsync(Context.ConnectionId, Group(store), Context.ConnectionAborted).ConfigureAwait(false);
        await base.OnConnectedAsync().ConfigureAwait(false);
    }
}
