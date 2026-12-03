using Amazon.SecurityToken.Model;
using Azure.Core;

namespace Fitz.WorkloadIdentity;

static class WorkloadTokens
{
    internal static async ValueTask<string> GetAwsTokenAsync(
        Func<GetWebIdentityTokenRequest, CancellationToken, Task<GetWebIdentityTokenResponse>> getToken,
        string audience,
        CancellationToken ct
    )
    {
        var response = await getToken(new GetWebIdentityTokenRequest
        {
            Audience = [audience],
            SigningAlgorithm = "RS256",
            DurationSeconds = 300,
        }, ct).ConfigureAwait(false);

        return RequireFreshToken(response.WebIdentityToken, response.Expiration);
    }

    internal static async ValueTask<string> GetAzureTokenAsync(
        Func<TokenRequestContext, CancellationToken, ValueTask<AccessToken>> getToken,
        TokenRequestContext request,
        CancellationToken ct
    )
    {
        var response = await getToken(request, ct).ConfigureAwait(false);
        return RequireFreshToken(response.Token, response.ExpiresOn);
    }

    internal static async ValueTask<string> ReadProjectedTokenAsync(string path, CancellationToken ct)
    {
        var token = (await File.ReadAllTextAsync(path, ct).ConfigureAwait(false)).Trim();
        return string.IsNullOrEmpty(token)
            ? throw new InvalidOperationException("The projected ServiceAccount token file is empty.")
            : token;
    }

    static string RequireFreshToken(string? token, DateTimeOffset? expiresOn)
    {
        if (string.IsNullOrWhiteSpace(token) || expiresOn is null
            || expiresOn <= TimeProvider.System.GetUtcNow().AddSeconds(30))
        {
            throw new InvalidOperationException("The identity provider returned no usable token.");
        }

        return token;
    }
}
