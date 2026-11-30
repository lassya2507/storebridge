using System.Net;
using CloudService.Dashboard;

namespace CloudService.Tests;

/// <summary>
/// The page as serve ships it (ADR 016, decision 3): from its folder, with a policy that lets only
/// this site's scripts run, never a source map, and index.html checked again on every load. The
/// folder here is made by the test, so these run without an npm build.
/// </summary>
public sealed partial class DashboardTests
{
    [Fact]
    public async Task The_page_is_served_with_a_policy_that_runs_only_this_sites_scripts_and_never_a_source_map()
    {
        var page = PageFolder();
        var (_, client) = await StartAsync(("CloudService:Dashboard:PageFolder", page));

        using var index = await client.GetAsync("/", Ct);
        Assert.Equal(HttpStatusCode.OK, index.StatusCode);
        Assert.Equal("text/html", index.Content.Headers.ContentType?.MediaType);
        Assert.Contains("<div id=\"root\">", await index.Content.ReadAsStringAsync(Ct), StringComparison.Ordinal);
        Assert.Equal(DashboardApp.ContentSecurityPolicy, index.Headers.GetValues("Content-Security-Policy").Single());
        Assert.Equal("default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; " +
                     "base-uri 'none'; form-action 'self'; frame-ancestors 'none'", DashboardApp.ContentSecurityPolicy);
        Assert.Equal("no-referrer", index.Headers.GetValues("Referrer-Policy").Single());
        Assert.Equal("nosniff", index.Headers.GetValues("X-Content-Type-Options").Single());
        Assert.Equal("no-cache", index.Headers.CacheControl?.ToString()); // a new build shows at the next load

        using var script = await client.GetAsync("/assets/index-abc123.js", Ct);
        Assert.Equal(HttpStatusCode.OK, script.StatusCode);
        Assert.Equal("public, max-age=31536000, immutable", script.Headers.CacheControl?.ToString()); // named by its hash

        using var map = await client.GetAsync("/assets/index-abc123.js.map", Ct);
        Assert.Equal(HttpStatusCode.NotFound, map.StatusCode); // even though the file is there
    }

    [Fact]
    public async Task Every_api_answer_carries_the_same_policy()
    {
        var (_, client) = await StartAsync(("CloudService:Dashboard:PageFolder", PageFolder()));
        using var refused = await GetAsync(client, "/api/session", null);

        Assert.Equal(HttpStatusCode.Unauthorized, refused.StatusCode);
        Assert.Equal(DashboardApp.ContentSecurityPolicy, refused.Headers.GetValues("Content-Security-Policy").Single());
        Assert.Equal("no-referrer", refused.Headers.GetValues("Referrer-Policy").Single());
    }

    [Fact]
    public async Task Serve_refuses_to_start_with_a_page_folder_that_has_no_page()
    {
        var empty = Directory.CreateDirectory(Path.Combine(_keys, "empty-page")).FullName;
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => BuildAsync(null, ("CloudService:Dashboard:PageFolder", empty)));
        Assert.Contains("index.html", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Without_a_page_folder_serve_answers_the_api_and_nothing_at_the_root()
    {
        var (_, client) = await StartAsync();
        using var root = await client.GetAsync("/", Ct);
        Assert.Equal(HttpStatusCode.NotFound, root.StatusCode);
    }

    /// <summary>A built page as Vite lays it out, with a source map that must never be served. Removed with the keys folder.</summary>
    private string PageFolder()
    {
        var page = Directory.CreateDirectory(Path.Combine(_keys, "page", "assets")).Parent!.FullName;
        File.WriteAllText(Path.Combine(page, "index.html"),
            "<!doctype html><html><head><script type=\"module\" src=\"/assets/index-abc123.js\"></script></head><body><div id=\"root\"></div></body></html>");
        File.WriteAllText(Path.Combine(page, "assets", "index-abc123.js"), "console.log('page');");
        File.WriteAllText(Path.Combine(page, "assets", "index-abc123.js.map"), "{\"version\":3}");
        return page;
    }
}
