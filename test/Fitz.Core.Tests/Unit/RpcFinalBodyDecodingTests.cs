using System.Runtime.ExceptionServices;
using System.Text;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcFinalBodyDecodingTests
{
    [Theory]
    [InlineData("")]
    [InlineData("done")]
    [InlineData("{\"ok\":true}")]
    [InlineData("\u0001")]
    public async Task ShouldRaiseNoExceptionGivenSuccessfulFinalBodyWhenResponseArrives(string body)
    {
        // Arrange
        using var harness = new RpcCallHarness();
        List<Exception> raised = [];
        harness.OnRequest = () =>
        {
            raised = ExceptionsDuring(() => harness.Respond(0, Encoding.UTF8.GetBytes(body), isEnd: true));
            return Task.CompletedTask;
        };
        var received = new StringBuilder();

        // Act
        await foreach (var frame in harness.Call())
            received.Append(Encoding.UTF8.GetString(frame.Body.Span));

        // Assert
        Assert.Equal(body, received.ToString());
        Assert.Empty(raised);
    }

    [Fact]
    public void ShouldTreatBodyAsDataGivenMalformedErrorFrameWhenDecoding()
    {
        // Arrange
        var valid = RpcWire.EncodeTerminalError(FitzErrorCodes.RpcTimeout, "late", errorClass: 7, effect: 1);
        var unknownEffect = valid.ToArray();
        unknownEffect[4] = 3;
        var malformed = Enumerable.Range(0, valid.Length).Select(length => valid[..length]).ToList();
        malformed.Add([.. valid, 0]);
        malformed.Add(unknownEffect);

        // Act
        var decoded = malformed.Select(static body => RpcWire.TryDecodeTerminalError(body));

        // Assert
        Assert.All(decoded, static error => Assert.Null(error));
        Assert.All(malformed, static body => Assert.Throws<ProtocolException>(() => { _ = ResponseError.Read(body); }));
    }

    [Fact]
    public void ShouldKeepEveryFieldGivenErrorFrameWhenDecoding()
    {
        // Arrange
        var body = RpcWire.EncodeTerminalError(FitzErrorCodes.RpcTimeout, "late", errorClass: 11, effect: 2);

        // Act
        var error = RpcWire.TryDecodeTerminalError(body);

        // Assert
        Assert.NotNull(error);
        Assert.Equal("late", error.Message);
        Assert.Equal("TIMEOUT", error.Code);
        Assert.Equal(FitzErrorCodes.RpcTimeout, error.DomainCode);
        Assert.Equal((byte)6, error.ErrorClass);
        Assert.Equal((byte)2, error.ErrorEffect);
    }

    // The harness delivers on the calling thread, so other tests' exceptions are left out.
    static List<Exception> ExceptionsDuring(Action action)
    {
        var thread = Environment.CurrentManagedThreadId;
        var raised = new List<Exception>();

        void OnFirstChance(object? sender, FirstChanceExceptionEventArgs args)
        {
            if (Environment.CurrentManagedThreadId == thread)
                raised.Add(args.Exception);
        }

        AppDomain.CurrentDomain.FirstChanceException += OnFirstChance;

        try
        {
            action();
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= OnFirstChance;
        }

        return raised;
    }
}
