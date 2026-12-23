using System.Net.WebSockets;
using Azure.Identity;
using Cntryl.Fitz;
using AwsClientException = Amazon.Runtime.AmazonClientException;
using AwsServiceException = Amazon.Runtime.AmazonServiceException;

namespace Fitz.WorkloadIdentity;

static class WorkloadClient
{
    /// <summary>Connects and stays connected until Ctrl+C.</summary>
    /// <param name="config">The endpoint and the token provider of the workload.</param>
    /// <returns>The process exit code.</returns>
    internal static async Task<int> RunAsync(ClientConfig config)
    {
        using var shutdown = new CancellationTokenSource();
        Console.CancelKeyPress += Cancel;

        try
        {
            var client = new FitzClient(config);
            await using var clientLifetime = client.ConfigureAwait(false);
            await client.ConnectAsync(shutdown.Token).ConfigureAwait(false);
            await Console.Out.WriteLineAsync("Connected to Fitz. Press Ctrl+C to close.").ConfigureAwait(false);
            await Task.Delay(Timeout.InfiniteTimeSpan, shutdown.Token).ConfigureAwait(false);
            return 0;
        }
        catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
        {
            return 0;
        }
        catch (Exception error) when (error is FitzException or InvalidOperationException or WebSocketException or OperationCanceledException
            or TimeoutException or IOException or UnauthorizedAccessException or AuthenticationFailedException
            or AwsServiceException or AwsClientException)
        {
            await Console.Error.WriteLineAsync("Fitz connection failed. Check the endpoint, identity configuration, and broker grant.")
                .ConfigureAwait(false);
            return 1;
        }
        finally
        {
            Console.CancelKeyPress -= Cancel;
        }

        void Cancel(object? sender, ConsoleCancelEventArgs args)
        {
            args.Cancel = true;
            shutdown.Cancel();
        }
    }
}
