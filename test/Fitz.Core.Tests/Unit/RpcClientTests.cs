using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcClientTests
{
    [Fact]
    public async Task ShouldRejectNullHandlerGivenWorkerRegistrationWhenBeforeTransport()
    {
        // Arrange
        var requestCalled = false;

        // Act
        using var rpc = new RpcClient(
            (_, _, _) =>
            {
                requestCalled = true;
                return Task.FromResult(Array.Empty<byte>());
            },
            registerNotificationHandler: (_, _) => new TestRegistration());


        // Assert
        await Assert.ThrowsAsync<ArgumentNullException>(() => rpc.RegisterWorkerAsync(
            "rpc://prod/app/*",
            null!));

        Assert.False(requestCalled);
    }

    [Fact]
    public async Task ShouldReturnTypedErrorGivenEmptyResponseWhenRegisteringWorker()
    {
        // Arrange
        // Act
        // Assert
        using var rpc = new RpcClient(
            (_, _, _) => Task.FromResult(Array.Empty<byte>()),
            registerNotificationHandler: (_, _) => new TestRegistration());

        var error = await Assert.ThrowsAsync<RpcException>(() => rpc.RegisterWorkerAsync(
            "rpc://prod/app/*",
            (_, _, _) => ValueTask.CompletedTask));

        Assert.Equal("REGISTER_INVALID_RESPONSE", error.Code);
    }

    [Fact]
    public async Task ShouldRegisterOneResponseHandlerAcrossMultipleCallsGivenRpcClientWhenOperationRuns()
    {
        // Arrange
        Action<byte[]>? responseHandler = null;

        // Act
        var responseRegistrations = 0;

        // Assert
        using var rpc = new RpcClient(
            (_, payload, _) =>
            {
                var request = new BinaryBufferReader(payload);
                var correlationId = request.ReadBytes(16);
                using var response = new BinaryBufferWriter();
                response.WriteBytes(correlationId);
                response.WriteU64(0);
                response.WriteU8(1);
                response.WriteU32(0);
                responseHandler!(response.Build());
                return Task.FromResult(Array.Empty<byte>());
            },
            registerNotificationHandler: (messageType, handler) =>
            {
                if (messageType == MessageTypes.RpcResponse)
                {
                    responseRegistrations++;
                    responseHandler = handler;
                }

                return new TestRegistration();
            });

        await DrainAsync(rpc.CallStreamingAsync("rpc://prod/app/one", ReadOnlyMemory<byte>.Empty));
        await DrainAsync(rpc.CallStreamingAsync("rpc://prod/app/two", ReadOnlyMemory<byte>.Empty));

        Assert.Equal(1, responseRegistrations);

        static async Task DrainAsync(IAsyncEnumerable<RpcResponseFrame> responses)
        {
            await foreach (var _ in responses)
            {
            }
        }
    }

    [Fact]
    public void ShouldValidateRouteBeforeRpcCallIsEnumeratedGivenRpcClientWhenOperationRuns()
    {
        // Arrange
        // Act
        // Assert
        using var rpc = new RpcClient((_, _, _) => Task.FromResult(Array.Empty<byte>()));

        var exception = Assert.Throws<ArgumentException>(() =>
            rpc.CallStreamingAsync("not-a-route", ReadOnlyMemory<byte>.Empty));

        Assert.Equal("route", exception.ParamName);
    }

    [Fact]
    public async Task ShouldRegisterRequestHandlerOnceGivenConcurrentWorkerRegistrationWhenRpcOperationRuns()
    {
        // Arrange
        var bothRequestsStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseResponses = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var requestCount = 0;

        // Act
        var handlerRegistrations = 0;

        // Assert
        using var rpc = new RpcClient(
            async (_, _, _) =>
            {
                if (Interlocked.Increment(ref requestCount) == 2)
                {
                    bothRequestsStarted.TrySetResult();
                }

                await releaseResponses.Task;
                return new byte[] { 0, 0, 0, 0, 0 };
            },
            registerNotificationHandler: (messageType, _) =>
            {
                if (messageType == MessageTypes.RpcRequest)
                    Interlocked.Increment(ref handlerRegistrations);

                return new TestRegistration();
            });

        var first = rpc.RegisterWorkerAsync("rpc://prod/app/one", (_, _, _) => ValueTask.CompletedTask);
        var second = rpc.RegisterWorkerAsync("rpc://prod/app/two", (_, _, _) => ValueTask.CompletedTask);
        await bothRequestsStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));
        releaseResponses.TrySetResult();

        await using var firstRegistration = await first;
        await using var secondRegistration = await second;
        Assert.Equal(1, handlerRegistrations);
    }

    [Fact]
    public async Task ShouldSendRpcRequestAndYieldResponseFramesGivenValidStreamWhenInvokingRpc()
    {
        // Arrange
        ushort seenMessageType = 0;
        byte[]? seenPayload = null;
        Action<byte[]>? responseHandler = null;
        var requestSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var rpc = new RpcClient(
            (messageType, payload, _) =>
            {
                if (messageType == MessageTypes.RpcRequest)
                {
                    seenMessageType = messageType;
                    seenPayload = payload;
                    requestSent.TrySetResult();
                }

                return Task.FromResult(Array.Empty<byte>());
            },
            registerNotificationHandler: (messageType, handler) =>
            {
                if (messageType == MessageTypes.RpcResponse)
                    responseHandler = handler;

                return new TestRegistration();
            });

        // Act
        var frames = new List<RpcResponseFrame>();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var task = Task.Run(async () =>
        {
            await foreach (var _ in rpc.CallStreamingAsync("rpc://prod/app/echo", new ReadOnlyMemory<byte>("ping"u8.ToArray()), cts.Token))
            {
                frames.Add(_);
            }
        });

        await requestSent.Task.WaitAsync(cts.Token);
        Assert.NotNull(responseHandler);
        using var notification = new BinaryBufferWriter();
        var requestReader = new BinaryBufferReader(seenPayload!);
        var correlationId = requestReader.ReadBytes(16);
        notification.WriteBytes(correlationId);
        notification.WriteU64(0);
        notification.WriteU8(1);
        notification.WriteU32(4);
        notification.WriteBytes("pong"u8);
        responseHandler!(notification.Build());

        await task;

        // Assert
        Assert.Equal(MessageTypes.RpcRequest, seenMessageType);
        Assert.NotNull(seenPayload);
        Assert.Single(frames);
        Assert.Equal("pong", System.Text.Encoding.UTF8.GetString(frames[0].Body.Span));

        var reader = new BinaryBufferReader(seenPayload!);
        _ = reader.ReadBytes(16);
        Assert.Equal("rpc://prod/app/echo", reader.ReadString());
        Assert.Equal((uint)4, reader.ReadU32());
        Assert.Equal("ping", System.Text.Encoding.UTF8.GetString(reader.ReadBytes(4)));
        Assert.Equal((byte)0, reader.ReadU8());
        Assert.True(reader.IsEof);
    }

    [Fact]
    public async Task ShouldThrowRpcExceptionGivenTerminalErrorResponseWhenCallingRpc()
    {
        // Arrange
        // Act
        Action<byte[]>? responseHandler = null;
        using var rpc = new RpcClient(
            (_, payload, _) =>
            {
                var reader = new BinaryBufferReader(payload);
                var correlationId = reader.ReadBytes(16);

                using var notification = new BinaryBufferWriter();
                notification.WriteBytes(correlationId);
                notification.WriteU64(0);
                notification.WriteU8(1);

                using var errorBody = new BinaryBufferWriter();
                errorBody.WriteU8(1);
                errorBody.WriteU32(TestErrorEnvelope.Fields(6050));
                errorBody.WriteString("worker missing");

                notification.WriteU32((uint)errorBody.WrittenMemory.Length);
                notification.WriteBytes(errorBody.WrittenSpan);
                responseHandler?.Invoke(notification.Build());

                return Task.FromResult(Array.Empty<byte>());
            },
            registerNotificationHandler: (messageType, handler) =>
            {
                if (messageType == MessageTypes.RpcResponse)
                    responseHandler = handler;

                return new TestRegistration();
            });

        var ex = await Assert.ThrowsAsync<RpcException>(async () =>
        {
            await foreach (var _ in rpc.CallStreamingAsync("rpc://prod/app/echo", new ReadOnlyMemory<byte>("ping"u8.ToArray())))
            {
            }
        });

        // Assert
        Assert.Equal("WORKER_NOT_FOUND", ex.Code);
        Assert.Equal((byte)1, ex.Status);
        Assert.Equal((uint)6050, ex.DomainCode);
        Assert.Contains("worker missing", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData(6007u, "TIMEOUT", false)]
    [InlineData(6050u, "WORKER_NOT_FOUND", false)]
    [InlineData(6005u, "BUSY", true)]
    [InlineData(6051u, "ROUTE_NOT_REGISTERED", true)]
    [InlineData(6052u, "CORRELATION_NOT_FOUND", false)]
    [InlineData(6053u, "INVALID_SEQUENCE", false)]
    [InlineData(6054u, "DUPLICATE_CORRELATION", false)]
    [InlineData(6055u, "WRONG_WORKER", false)]
    [InlineData(6001u, "UNAUTHORIZED", false)]
    [InlineData(6006u, "BACKEND_ERROR", false)]
    [InlineData(6002u, "INVALID_ROUTE", false)]
    [InlineData(6003u, "INVALID_SUBSCRIPTION_PATTERN", false)]
    [InlineData(6004u, "SUBSCRIPTION_LIMIT", false)]
    public async Task ShouldMapCanonicalErrorGivenRpcDomainCodeWhenCallTerminates(
        uint domainCode,
        string expectedCode,
        bool retryable
    )
    {
        // Arrange
        Action<byte[]>? responseHandler = null;
        using var rpc = new RpcClient(
            (_, payload, _) =>
            {
                var request = new BinaryBufferReader(payload);
                var correlationId = request.ReadBytes(16);

                using var errorBody = new BinaryBufferWriter();
                errorBody.WriteU8(1);
                errorBody.WriteU32(TestErrorEnvelope.Fields(domainCode));
                errorBody.WriteString(expectedCode);

                using var response = new BinaryBufferWriter();
                response.WriteBytes(correlationId);
                response.WriteU64(0);
                response.WriteU8(1);
                response.WriteU32((uint)errorBody.WrittenMemory.Length);
                response.WriteBytes(errorBody.WrittenSpan);
                responseHandler!(response.Build());
                return Task.FromResult(Array.Empty<byte>());
            },
            registerNotificationHandler: (messageType, handler) =>
            {
                if (messageType == MessageTypes.RpcResponse)
                    responseHandler = handler;

                return new TestRegistration();
            });

        // Act
        var error = await Assert.ThrowsAsync<RpcException>(async () =>
        {
            await foreach (var _ in rpc.CallStreamingAsync("rpc://prod/app/error", ReadOnlyMemory<byte>.Empty))
            {
            }
        });

        // Assert
        Assert.Equal(expectedCode, error.Code);
        Assert.Equal(domainCode, error.DomainCode);
        Assert.Equal(retryable, Retryability.IsRetryable(error));
    }

    [Fact]
    public async Task ShouldRejectMalformedControlSuccessGivenMissingLengthWhenRegisteringWorker()
    {
        // Arrange
        using var rpc = new RpcClient(
            (_, _, _) => Task.FromResult(new byte[] { 0, 0 }),
            registerNotificationHandler: (_, _) => new TestRegistration());

        // Act
        var act = () => rpc.RegisterWorkerAsync(
            "rpc://prod/app/*",
            (_, _, _) => ValueTask.CompletedTask);

        // Assert
        await Assert.ThrowsAsync<ProtocolException>(act);
    }

    [Fact]
    public async Task ShouldRegisterWorkerAndDispatchRequestGivenIncomingRpcMessageWhenRpcOperationRuns()
    {
        // Arrange
        ushort seenMessageType = 0;
        byte[]? seenPayload = null;
        Action<byte[]>? incomingHandler = null;
        var requestTcs = new TaskCompletionSource<RpcRequest>(TaskCreationOptions.RunContinuationsAsynchronously);

        using var rpc = new RpcClient(
            (messageType, payload, _) =>
            {
                seenMessageType = messageType;
                seenPayload = payload;

                using var writer = new BinaryBufferWriter();
                writer.WriteU8(0);
                writer.WriteU32(0);
                return Task.FromResult(writer.Build());
            },
            (_, _, _) => Task.CompletedTask,
            (messageType, handler) =>
            {
                if (messageType == MessageTypes.RpcRequest)
                    incomingHandler = handler;

                return new TestRegistration();
            });

        await using var registration = await rpc.RegisterWorkerAsync(
            "rpc://prod/app/echo",
            (req, _, _) =>
            {
                requestTcs.TrySetResult(req);
                return ValueTask.CompletedTask;
            },
            new RpcWorkerOptions { MaxConcurrency = 7 });

        Assert.Equal("rpc://prod/app/echo", registration.Pattern);

        // Act
        Assert.NotNull(incomingHandler);
        using var incoming = new BinaryBufferWriter();
        incoming.WriteBytes(new byte[16]);
        incoming.WriteString("rpc://prod/app/echo");
        incoming.WriteU32(4);
        incoming.WriteBytes("ping"u8);
        incoming.WriteU8(0);
        incomingHandler!(incoming.Build());

        var request = await requestTcs.Task.WaitAsync(TimeSpan.FromSeconds(1));

        // Assert
        Assert.Equal(MessageTypes.RpcSubscribeWorker, seenMessageType);
        Assert.NotNull(seenPayload);
        Assert.Equal("rpc://prod/app/echo", request.Route);
        Assert.Equal("ping", System.Text.Encoding.UTF8.GetString(request.Body.Span));

        var reader = new BinaryBufferReader(seenPayload!);
        Assert.Equal("rpc://prod/app/echo", reader.ReadString());
        Assert.Equal((uint)7, reader.ReadU32());
        Assert.Equal((byte)1, reader.ReadU8());
        Assert.True(reader.IsEof);
    }

    [Fact]
    public async Task ShouldReportErrorGivenWorkerHandlerFailureWhenDispatchingRequest()
    {
        // Arrange
        Action<ReadOnlyMemory<byte>>? incomingHandler = null;
        var reported = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        var response = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var rpc = new RpcClient(
            request: (_, _, _) => ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[] { 0, 0, 0, 0, 0 }),
            send: (type, payload, _) =>
            {
                Assert.Equal(MessageTypes.RpcResponse, type);
                response.TrySetResult(payload.ToArray());
                return ValueTask.CompletedTask;
            },
            registerNotificationHandler: (kind, handler) =>
            {
                if (kind == MessageTypes.RpcRequest)
                    incomingHandler = handler;

                return new TestRegistration();
            },
            onWorkerError: exception => reported.TrySetResult(exception));
        await using var registration = await rpc.RegisterWorkerAsync(
            "rpc://prod/app/failing",
            (_, _, _) => ValueTask.FromException(new InvalidOperationException("worker failed")));

        using var incoming = new BinaryBufferWriter();
        incoming.WriteBytes(new byte[16]);
        incoming.WriteString("rpc://prod/app/failing");
        incoming.WriteU32(0);
        incoming.WriteU8(0);
        incomingHandler!(incoming.Build());


        // Act
        var exception = await reported.Task.WaitAsync(TimeSpan.FromSeconds(1));

        // Assert
        Assert.IsType<InvalidOperationException>(exception);
        Assert.Equal("worker failed", exception.Message);
        var reply = new BinaryBufferReader(await response.Task.WaitAsync(TimeSpan.FromSeconds(1)));
        reply.ReadBytes(16);
        Assert.Equal(0UL, reply.ReadU64());
        Assert.Equal((byte)1, reply.ReadU8());
        var body = new BinaryBufferReader(reply.ReadBytes(reply.ReadU32()));
        Assert.Equal((byte)1, body.ReadU8());
        Assert.Equal(FitzErrorCodes.RpcBackendError, body.ReadU16());
    }

    [Fact]
    public async Task ShouldSerializeResponsesGivenConcurrentSendsWhenWorkerEndsStream()
    {
        // Arrange
        Action<ReadOnlyMemory<byte>>? incomingHandler = null;
        var sentPayloads = new List<byte[]>();
        var sentSync = new object();
        var activeSends = 0;
        var maxActiveSends = 0;
        var completed = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var rpc = new RpcClient(
            request: (_, _, _) => ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[] { 0, 0, 0, 0, 0 }),
            send: async (messageType, payload, sendCancellationToken) =>
            {
                // The cleanup acknowledgement follows the handler, so it can arrive during the assertions.
                if (messageType != MessageTypes.RpcResponse)
                    return;

                var active = Interlocked.Increment(ref activeSends);
                lock (sentSync)
                {
                    maxActiveSends = Math.Max(maxActiveSends, active);
                }
                await Task.Delay(25, sendCancellationToken);
                lock (sentSync)
                {
                    sentPayloads.Add(payload.ToArray());
                }
                Interlocked.Decrement(ref activeSends);
            },
            registerNotificationHandler: (kind, handler) =>
            {
                if (kind == MessageTypes.RpcRequest)
                    incomingHandler = handler;

                return new TestRegistration();
            });
        await using var registration = await rpc.RegisterWorkerAsync(
            "rpc://prod/app/stream",
            async (_, writer, workerCancellationToken) =>
            {
                await Task.WhenAll(
                    writer.SendAsync("first"u8.ToArray(), ct: workerCancellationToken).AsTask(),
                    writer.SendAsync("last"u8.ToArray(), isEnd: true, workerCancellationToken).AsTask());
                var afterEnd = await Record.ExceptionAsync(() => writer.SendAsync("late"u8.ToArray(), ct: workerCancellationToken).AsTask());
                completed.TrySetResult(afterEnd);
            },
            new RpcWorkerOptions { MaxConcurrency = 2 });

        using var incoming = new BinaryBufferWriter();
        incoming.WriteBytes(new byte[16]);
        incoming.WriteString("rpc://prod/app/stream");
        incoming.WriteU32(0);
        incoming.WriteU8(0);
        incomingHandler!(incoming.Build());


        // Act
        var afterEndError = await completed.Task.WaitAsync(TimeSpan.FromSeconds(1));

        // Assert
        Assert.IsType<InvalidOperationException>(afterEndError);
        Assert.Equal(1, maxActiveSends);
        Assert.Equal(2, sentPayloads.Count);
        Assert.Equal(new ulong[] { 0, 1 }, sentPayloads.Select(ReadSequence));

        static ulong ReadSequence(byte[] payload)
        {
            var reader = new BinaryBufferReader(payload);
            _ = reader.ReadBytes(16);
            return reader.ReadU64();
        }
    }

    [Theory]
    [InlineData(0u)]
    [InlineData(1025u)]
    public async Task ShouldRejectWorkerConcurrencyOutsideWireRangeGivenRpcClientWhenOperationRuns(uint maxConcurrency)
    {
        // Arrange
        var requestCalled = false;
        using var rpc = new RpcClient(
            (_, _, _) =>
            {
                requestCalled = true;
                return Task.FromResult(Array.Empty<byte>());
            },
            (_, _, _) => Task.CompletedTask,
            (_, _) => new TestRegistration());

        // Act
        var error = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            rpc.RegisterWorkerAsync(
                "rpc://prod/app/echo",
                (_, _, _) => ValueTask.CompletedTask,
                new RpcWorkerOptions { MaxConcurrency = maxConcurrency }));

        // Assert
        Assert.Equal("options", error.ParamName);
        Assert.False(requestCalled);
    }

    [Theory]
    [InlineData(1u)]
    [InlineData(1024u)]
    public async Task ShouldEncodeWorkerConcurrencyAtWireBoundariesGivenRpcClientWhenOperationRuns(uint maxConcurrency)
    {
        // Arrange
        byte[]? seenPayload = null;
        using var rpc = new RpcClient(
            (_, payload, _) =>
            {
                seenPayload = payload.ToArray();
                using var writer = new BinaryBufferWriter();
                writer.WriteU8(0);
                writer.WriteU32(0);
                return Task.FromResult(writer.Build());
            },
            (_, _, _) => Task.CompletedTask,
            (_, _) => new TestRegistration());

        // Act
        await using var registration = await rpc.RegisterWorkerAsync(
            "rpc://prod/app/echo",
            (_, _, _) => ValueTask.CompletedTask,
            new RpcWorkerOptions { MaxConcurrency = maxConcurrency });

        // Assert
        Assert.NotNull(seenPayload);
        var reader = new BinaryBufferReader(seenPayload!);
        Assert.Equal("rpc://prod/app/echo", reader.ReadString());
        Assert.Equal(maxConcurrency, reader.ReadU32());
        Assert.Equal((byte)1, reader.ReadU8());
        Assert.True(reader.IsEof);
    }

    [Fact]
    public async Task ShouldTimeOutGivenNoWorkerResponseWhenCallAwaited()
    {
        // Arrange
        using var rpc = new RpcClient(
            (_, _, _) =>
            {
                using var writer = new BinaryBufferWriter();
                return Task.FromResult(Array.Empty<byte>());
            },
            registerNotificationHandler: (_, _) => new TestRegistration(),
            connectionTimeout: TimeSpan.FromMilliseconds(50));

        // Act
        var ex = await Assert.ThrowsAsync<RequestTimeoutException>(async () =>
        {
            await foreach (var _ in rpc.CallStreamingAsync("rpc://prod/app/slow", "ping"u8.ToArray()))
            {
            }
        });

        // Assert
        Assert.Contains("timed out", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ShouldThrowOperationCanceledGivenCanceledTokenWhenCallingRpc()
    {
        // Arrange
        // Act
        // Assert
        using var rpc = new RpcClient(
            (_, _, _) =>
            {
                using var writer = new BinaryBufferWriter();
                return Task.FromResult(Array.Empty<byte>());
            },
            registerNotificationHandler: (_, _) => new TestRegistration(),
            connectionTimeout: TimeSpan.FromSeconds(1));

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        // Act / Assert
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await foreach (var _ in rpc.CallStreamingAsync("rpc://prod/app/cancel", "ping"u8.ToArray(), cts.Token))
            {
            }
        });
    }

    [Fact]
    public async Task ShouldSendNegotiatedBudgetAndResolveCallerCancellationGivenCancelledCall()
    {
        // Arrange
        Action<byte[]>? lifecycleHandler = null;
        byte[]? requestPayload = null;
        var requestSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancellationSent = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var rpc = new RpcClient(
            (_, _, _) => Task.FromResult(Array.Empty<byte>()),
            send: (messageType, payload, _) =>
            {
                if (messageType == MessageTypes.RpcRequest)
                {
                    requestPayload = payload.ToArray();
                    requestSent.TrySetResult();
                }


                if (messageType == MessageTypes.RpcCancel)
                {
                    cancellationSent.TrySetResult(payload.ToArray());
                }

                return Task.CompletedTask;
            },
            registerNotificationHandler: (messageType, handler) =>
            {
                if (messageType == MessageTypes.RpcLifecycle)
                {
                    lifecycleHandler = handler;
                }

                return new TestRegistration();
            });
        using var cts = new CancellationTokenSource();
        var call = rpc.CallStreamingAsync("rpc://prod/app/cancel", "ping"u8.ToArray(), TimeSpan.FromSeconds(5), cts.Token);

        // Act
        var enumeration = Task.Run(async () =>
        {
            await foreach (var _ in call)
            {
            }
        });
        await requestSent.Task.WaitAsync(TimeSpan.FromSeconds(1));
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => enumeration);
        var cancellationPayload = await cancellationSent.Task.WaitAsync(TimeSpan.FromSeconds(1));
        var correlationId = cancellationPayload.AsSpan(1, 16).ToArray();
        var lifecycleResult = new byte[18];
        lifecycleResult[0] = 4;
        correlationId.CopyTo(lifecycleResult, 1);
        lifecycleResult[17] = 2;
        lifecycleHandler!(lifecycleResult);

        // Assert
        var requestReader = new BinaryBufferReader(requestPayload!);
        _ = requestReader.ReadBytes(16);
        Assert.Equal("rpc://prod/app/cancel", requestReader.ReadString());
        _ = requestReader.ReadBytes(requestReader.ReadU32());
        Assert.Equal((byte)1, requestReader.ReadU8());
        Assert.InRange(requestReader.ReadU32(), 1u, 5000u);
        Assert.True(requestReader.IsEof);
        Assert.Equal((byte)1, cancellationPayload[0]);
        Assert.Equal((byte)1, cancellationPayload[17]);
        Assert.Equal(RpcCancellationOutcome.Forwarded, await call.Cancellation);
    }

    [Fact]
    public async Task ShouldCancelWorkerAndAcknowledgeCleanupGivenBrokerLifecycleSignal()
    {
        // Arrange
        Action<byte[]>? requestHandler = null;
        Action<byte[]>? lifecycleHandler = null;
        byte[]? registrationPayload = null;
        var handlerStarted = new TaskCompletionSource<(RpcRequest Request, CancellationToken Token)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cleanupAck = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var rpc = new RpcClient(
            (messageType, payload, _) =>
            {
                if (messageType == MessageTypes.RpcSubscribeWorker)
                {
                    registrationPayload = payload.ToArray();
                }

                return Task.FromResult(new byte[] { 0, 0, 0, 0, 0 });
            },
            send: (messageType, payload, _) =>
            {
                if (messageType == MessageTypes.RpcCancel)
                {
                    cleanupAck.TrySetResult(payload.ToArray());
                }

                return Task.CompletedTask;
            },
            registerNotificationHandler: (messageType, handler) =>
            {
                if (messageType == MessageTypes.RpcRequest)
                {
                    requestHandler = handler;
                }


                if (messageType == MessageTypes.RpcLifecycle)
                {
                    lifecycleHandler = handler;
                }

                return new TestRegistration();
            });
        await using var registration = await rpc.RegisterWorkerAsync(
            "rpc://prod/app/worker",
            async (request, _, ct) =>
            {
                handlerStarted.TrySetResult((request, ct));
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            });
        var correlationId = new byte[16];
        correlationId[0] = 9;
        using var incoming = new BinaryBufferWriter();
        incoming.WriteBytes(correlationId);
        incoming.WriteString("rpc://prod/app/worker");
        incoming.WriteU32(4);
        incoming.WriteBytes("work"u8);
        incoming.WriteU8(1);
        incoming.WriteU32(3000);

        // Act
        requestHandler!(incoming.Build());
        var started = await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));
        var cancellation = new byte[18];
        cancellation[0] = 2;
        correlationId.CopyTo(cancellation, 1);
        cancellation[17] = 1;
        lifecycleHandler!(cancellation);
        var ack = await cleanupAck.Task.WaitAsync(TimeSpan.FromSeconds(1));

        // Assert
        Assert.True(started.Token.IsCancellationRequested);
        Assert.InRange(started.Request.RemainingTime!.Value.TotalMilliseconds, 0, 3000);
        var subscriptionReader = new BinaryBufferReader(registrationPayload!);
        Assert.Equal("rpc://prod/app/worker", subscriptionReader.ReadString());
        Assert.Equal(1u, subscriptionReader.ReadU32());
        Assert.Equal((byte)1, subscriptionReader.ReadU8());
        Assert.True(subscriptionReader.IsEof);
        Assert.Equal((byte)3, ack[0]);
        Assert.Equal(correlationId, ack[1..]);
    }

    [Fact]
    public async Task ShouldThrowConnectionExceptionGivenConnectionClosedWhenCallingRpc()
    {
        // Arrange
        using var connectionClosed = new CancellationTokenSource();
        using var rpc = new RpcClient(
            (_, _, _) =>
            {
                using var writer = new BinaryBufferWriter();
                return Task.FromResult(Array.Empty<byte>());
            },
            registerNotificationHandler: (_, _) => new TestRegistration(),
            getConnectionClosedToken: () => connectionClosed.Token,
            connectionTimeout: TimeSpan.FromSeconds(1));

        var callTask = Task.Run(async () =>
        {
            await foreach (var _ in rpc.CallStreamingAsync("rpc://prod/app/disconnect", "ping"u8.ToArray()))
            {
            }
        });

        // Act
        await Task.Delay(50);
        await connectionClosed.CancelAsync();

        var ex = await Assert.ThrowsAsync<ConnectionException>(() => callTask);

        // Assert
        Assert.Equal("Connection closed or reset", ex.Message);
    }

}
