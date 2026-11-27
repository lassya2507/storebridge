using System.Net;
using EdgeAgent.Scheduling;
using Microsoft.Extensions.Time.Testing;

namespace EdgeAgent.Tests;

public sealed class SchedulingTokensTests : IDisposable
{
    private const string Secret = "a-test-secret-of-32-characters!!";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 23, 12, 0, 0, TimeSpan.Zero));
    private readonly TokenEndpoint _endpoint = new();
    private readonly SchedulingTokens _tokens;

    public SchedulingTokensTests()
    {
        _tokens = new SchedulingTokens(
            () => new HttpClient(_endpoint, disposeHandler: false) { BaseAddress = new Uri("https://scheduling.test/") },
            new SchedulingApiOptions { ClientId = "edge-agent", ClientSecret = Secret }, _time);
    }

    public void Dispose()
    {
        _tokens.Dispose();
        _endpoint.Dispose();
    }

    [Fact]
    public async Task A_token_is_reused_until_shortly_before_it_expires()
    {
        var first = await _tokens.GetAsync(null, Ct);
        _time.Advance(TimeSpan.FromSeconds(269)); // a 300 s token is renewed 30 s early
        Assert.Equal(first, await _tokens.GetAsync(null, Ct));

        _time.Advance(TimeSpan.FromSeconds(1));
        Assert.NotEqual(first, await _tokens.GetAsync(null, Ct));
        Assert.Equal(2, _tokens.Requested);
    }

    [Fact]
    public async Task The_client_credentials_go_in_a_form_posted_to_the_token_endpoint()
    {
        await _tokens.GetAsync(null, Ct);

        Assert.Equal((HttpMethod.Post, "/oauth/token"), (_endpoint.LastMethod, _endpoint.LastPath));
        Assert.Equal($"grant_type=client_credentials&client_id=edge-agent&client_secret={Uri.EscapeDataString(Secret)}", _endpoint.LastBody);
    }

    [Fact]
    public async Task A_refused_token_is_renewed_once_even_when_two_requests_report_it()
    {
        var old = await _tokens.GetAsync(null, Ct);

        var renewed = await _tokens.GetAsync(rejected: old, Ct);
        Assert.NotEqual(old, renewed);
        Assert.Equal(renewed, await _tokens.GetAsync(rejected: old, Ct)); // the second report finds it already renewed
        Assert.Equal(2, _tokens.Requested);
    }

    [Fact]
    public async Task A_refused_token_request_fails_closed()
    {
        _endpoint.Status = HttpStatusCode.Unauthorized;

        var e = await Assert.ThrowsAsync<HttpRequestException>(() => _tokens.GetAsync(null, Ct));
        Assert.Equal(HttpStatusCode.Unauthorized, e.StatusCode);
    }

    [Theory]
    [InlineData("""{"access_token":"","token_type":"Bearer","expires_in":300}""")]
    [InlineData("""{"access_token":"t","token_type":"mac","expires_in":300}""")]
    [InlineData("""{"access_token":"t","token_type":"Bearer","expires_in":0}""")]
    [InlineData("""{"token_type":"Bearer","expires_in":300}""")]
    public async Task A_token_response_without_the_basics_is_refused(string body)
    {
        _endpoint.Body = body;

        await Assert.ThrowsAsync<InvalidDataException>(() => _tokens.GetAsync(null, Ct));
    }

    [Fact]
    public async Task The_handler_retries_once_with_a_new_token_after_a_401()
    {
        using var api = new ScriptedApi(HttpStatusCode.Unauthorized, HttpStatusCode.OK);
        using var client = Client(api);

        var response = await client.GetAsync(new Uri("v1/stores/STORE-001/shifts", UriKind.Relative), Ct);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(2, api.Tokens.Distinct().Count()); // the retry carried the new token
        Assert.Equal(2, _tokens.Requested);
    }

    [Fact]
    public async Task A_second_401_goes_back_to_the_caller_instead_of_looping()
    {
        using var api = new ScriptedApi(HttpStatusCode.Unauthorized, HttpStatusCode.Unauthorized, HttpStatusCode.OK);
        using var client = Client(api);

        var response = await client.GetAsync(new Uri("v1/stores/STORE-001/shifts", UriKind.Relative), Ct);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Equal(2, api.Tokens.Count);
    }

    private HttpClient Client(HttpMessageHandler api) =>
        new(new BearerTokenHandler(_tokens) { InnerHandler = api }) { BaseAddress = new Uri("https://scheduling.test/") };

    /// <summary>Answers token requests with token-1, token-2, …</summary>
    private sealed class TokenEndpoint : HttpMessageHandler
    {
        private int _issued;

        public HttpStatusCode Status { get; set; } = HttpStatusCode.OK;

        public string? Body { get; set; }

        public HttpMethod? LastMethod { get; private set; }

        public string? LastPath { get; private set; }

        public string? LastBody { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            (LastMethod, LastPath) = (request.Method, request.RequestUri!.AbsolutePath);
            LastBody = await request.Content!.ReadAsStringAsync(cancellationToken);
            var body = Body ?? $$"""{"access_token":"token-{{++_issued}}","token_type":"Bearer","expires_in":300}""";
            return FakeSchedulingApi.Json(body, Status);
        }
    }

    /// <summary>Answers each request with the next status in the script, recording the token sent.</summary>
    private sealed class ScriptedApi(params HttpStatusCode[] script) : HttpMessageHandler
    {
        public List<string> Tokens { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Tokens.Add(request.Headers.Authorization!.Parameter!);
            return Task.FromResult(FakeSchedulingApi.Json("""{"data":[],"next_cursor":null}""", script[Tokens.Count - 1]));
        }
    }
}
