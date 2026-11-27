using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json.Serialization;

namespace EdgeAgent.Scheduling;

/// <summary>
/// Holds the agent's access token for the scheduling API. Gets one with the client ID and secret
/// (the OAuth 2.0 client-credentials grant), reuses it, and gets a new one shortly before it
/// expires or when the API refuses it. One per agent, so every request shares one token.
/// </summary>
public sealed class SchedulingTokens : IDisposable
{
    private readonly Func<HttpClient> _newClient;
    private readonly SchedulingApiOptions _options;
    private readonly TimeProvider _time;
    private readonly SemaphoreSlim _gate = new(1, 1); // one token request at a time; Python: asyncio.Lock
    private string? _token;
    private DateTimeOffset _renewAt;

    /// <param name="newClient">A client for the token endpoint, with its own retries.</param>
    public SchedulingTokens(Func<HttpClient> newClient, SchedulingApiOptions options, TimeProvider time)
    {
        _newClient = newClient ?? throw new ArgumentNullException(nameof(newClient));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _time = time ?? throw new ArgumentNullException(nameof(time));
    }

    /// <summary>Token requests made so far. Tests and the run script read it; it is never a secret.</summary>
    public int Requested { get; private set; }

    /// <param name="rejected">
    /// The token the API just refused (401), if any. A new one is fetched only if that is still the
    /// current token, so two requests refused at once cause one token request, not two.
    /// </param>
    /// <exception cref="HttpRequestException">The token endpoint refused: no token, no request (fail closed).</exception>
    public async Task<string> GetAsync(string? rejected, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_token is not null && _token != rejected && _time.GetUtcNow() < _renewAt)
            {
                return _token;
            }

            using var form = new FormUrlEncodedContent(new Dictionary<string, string>
            {
                ["grant_type"] = "client_credentials",
                ["client_id"] = _options.ClientId,
                ["client_secret"] = _options.ClientSecret,
            });
            using var client = _newClient();
            using var response = await client.PostAsync(new Uri("oauth/token", UriKind.Relative), form, cancellationToken).ConfigureAwait(false);
            Requested++;
            if (!response.IsSuccessStatusCode)
            {
                // The status goes into the error; the body does not, as it may echo what was sent.
                throw new HttpRequestException($"the token request was refused ({(int)response.StatusCode})", null, response.StatusCode);
            }

            var body = await response.Content.ReadFromJsonAsync<TokenResponse>(cancellationToken).ConfigureAwait(false);
            if (body is not { AccessToken.Length: > 0, ExpiresIn: > 0 }
                || !string.Equals(body.TokenType, "Bearer", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidDataException("the token response lacks access_token, token_type Bearer or a positive expires_in");
            }

            // Renew early, by a tenth of the lifetime and at most 30 s, so a token never expires
            // between being checked here and reaching the API.
            var lifetime = TimeSpan.FromSeconds(body.ExpiresIn);
            var margin = TimeSpan.FromTicks(Math.Min(lifetime.Ticks / 10, TimeSpan.FromSeconds(30).Ticks));
            _renewAt = _time.GetUtcNow() + lifetime - margin;
            return _token = body.AccessToken;
        }
        finally
        {
            _gate.Release();
        }
    }

    public void Dispose() => _gate.Dispose();

    private sealed record TokenResponse(
        [property: JsonPropertyName("access_token")] string? AccessToken,
        [property: JsonPropertyName("token_type")] string? TokenType,
        [property: JsonPropertyName("expires_in")] int ExpiresIn);
}

/// <summary>
/// Puts the bearer token on each request to the scheduling API. If the API answers 401 (the token
/// expired early, or was revoked), it gets a new token and sends the request once more. A second
/// 401 goes back to the caller: then the credentials themselves are wrong, and retrying would only
/// hammer the API. Python equivalent: a <c>requests.auth.AuthBase</c> that refreshes its token.
/// </summary>
public sealed class BearerTokenHandler(SchedulingTokens tokens) : DelegatingHandler
{
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        var token = await tokens.GetAsync(rejected: null, cancellationToken).ConfigureAwait(false);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        var response = await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
        if (response.StatusCode != HttpStatusCode.Unauthorized)
        {
            return response;
        }

        response.Dispose();
        var renewed = await tokens.GetAsync(rejected: token, cancellationToken).ConfigureAwait(false);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", renewed);
        return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
    }
}
