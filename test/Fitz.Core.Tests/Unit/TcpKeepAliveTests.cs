using System.Net;
using System.Net.Sockets;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class TcpKeepAliveTests
{
    const long Infinite = -TimeSpan.TicksPerMillisecond;
    const long Largest = long.MaxValue;
    const long OneSecond = TimeSpan.TicksPerSecond;
    const long TenSeconds = 10 * TimeSpan.TicksPerSecond;
    const long ThirtySeconds = 30 * TimeSpan.TicksPerSecond;

    [Theory]
    [InlineData(TenSeconds, ThirtySeconds, 10, 3, 40_000)]
    [InlineData(TenSeconds, 25 * TimeSpan.TicksPerSecond, 10, 3, 40_000)]
    [InlineData(OneSecond / 10, OneSecond / 4, 1, 3, 4_000)]
    [InlineData(TenSeconds, Largest, 10, 127, int.MaxValue)]
    [InlineData(Largest, ThirtySeconds, 32_767, 1, 65_534_000)]
    public void ShouldBoundSilenceGivenFiniteHeartbeatWhenDerivingSocketLimits(
        long intervalTicks,
        long timeoutTicks,
        int intervalSeconds,
        int retryCount,
        int userTimeoutMilliseconds
    )
    {
        // Arrange
        var heartbeat = Heartbeat(intervalTicks, timeoutTicks);

        // Act
        var limits = TcpKeepAlive.From(heartbeat);

        // Assert
        Assert.Equal(new TcpKeepAlive(intervalSeconds, retryCount, userTimeoutMilliseconds), limits);
    }

    [Fact]
    public void ShouldUseDefaultsGivenUnsetHeartbeatValuesWhenDerivingSocketLimits()
    {
        // Arrange
        var heartbeat = new HeartbeatOptions();

        // Act
        var limits = TcpKeepAlive.From(heartbeat);

        // Assert
        Assert.Equal(new TcpKeepAlive(10, 3, 40_000), limits);
    }

    [Theory]
    [InlineData(ThirtySeconds)]
    [InlineData(Infinite)]
    public void ShouldLeaveLimitsToPlatformGivenInfiniteIntervalWhenDerivingSocketLimits(long timeoutTicks)
    {
        // Arrange
        var heartbeat = Heartbeat(Infinite, timeoutTicks);

        // Act
        var limits = TcpKeepAlive.From(heartbeat);

        // Assert
        Assert.Equal(new TcpKeepAlive(null, null, null), limits);
    }

    [Fact]
    public void ShouldKeepProbingGivenInfiniteTimeoutWhenDerivingSocketLimits()
    {
        // Arrange
        var heartbeat = Heartbeat(TenSeconds, Infinite);

        // Act
        var limits = TcpKeepAlive.From(heartbeat);

        // Assert
        Assert.Equal(new TcpKeepAlive(10, 127, null), limits);
    }

    [Theory]
    [InlineData(Infinite, ThirtySeconds)]
    [InlineData(TenSeconds, Infinite)]
    [InlineData(OneSecond, Infinite)]
    [InlineData(Infinite, Infinite)]
    [InlineData(Largest, ThirtySeconds)]
    [InlineData(TenSeconds, Largest)]
    [InlineData(Largest, Largest)]
    public async Task ShouldNotDropSoonerThanDefaultGivenInfiniteOrLargeHeartbeatWhenSocketIsConfigured(
        long intervalTicks,
        long timeoutTicks
    )
    {
        // Arrange
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var byDefault = new TcpClient();
        using var configured = new TcpClient();
        await byDefault.ConnectAsync((IPEndPoint)listener.LocalEndpoint);
        await configured.ConnectAsync((IPEndPoint)listener.LocalEndpoint);
        TcpTransport.ConfigureKeepAlive(byDefault.Client, new HeartbeatOptions());

        // Act
        TcpTransport.ConfigureKeepAlive(configured.Client, Heartbeat(intervalTicks, timeoutTicks));

        // Assert
        Assert.InRange(SecondsToDrop(configured.Client), SecondsToDrop(byDefault.Client), long.MaxValue);
    }

    [Theory]
    [InlineData(TenSeconds, ThirtySeconds, 40_000)]
    [InlineData(TenSeconds, Infinite, 0)]
    [InlineData(Infinite, ThirtySeconds, 0)]
    public async Task ShouldBoundUnacknowledgedDataGivenHeartbeatWhenLinuxSocketIsConfigured(
        long intervalTicks,
        long timeoutTicks,
        int expectedMilliseconds
    )
    {
        // Arrange
        Assert.SkipUnless(OperatingSystem.IsLinux(), "TCP_USER_TIMEOUT exists only on Linux.");
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var client = new TcpClient();
        await client.ConnectAsync((IPEndPoint)listener.LocalEndpoint);

        // Act
        TcpTransport.ConfigureKeepAlive(client.Client, Heartbeat(intervalTicks, timeoutTicks));

        // Assert
        // IPPROTO_TCP and TCP_USER_TIMEOUT. Zero means the kernel default applies.
        var value = new byte[sizeof(int)];
        client.Client.GetRawSocketOption(6, 18, value);
        Assert.Equal(expectedMilliseconds, BitConverter.ToInt32(value));
    }

    static HeartbeatOptions Heartbeat(long intervalTicks, long timeoutTicks) =>
        new(Interval: new TimeSpan(intervalTicks), Timeout: new TimeSpan(timeoutTicks));

    static long SecondsToDrop(Socket socket) =>
        Read(socket, SocketOptionName.TcpKeepAliveTime)
        + ((long)Read(socket, SocketOptionName.TcpKeepAliveInterval) * Read(socket, SocketOptionName.TcpKeepAliveRetryCount));

    static int Read(Socket socket, SocketOptionName name) => (int)socket.GetSocketOption(SocketOptionLevel.Tcp, name)!;
}
