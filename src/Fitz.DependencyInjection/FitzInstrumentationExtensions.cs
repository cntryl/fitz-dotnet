using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace Cntryl.Fitz.DependencyInjection;

/// <summary>
/// Subscribes OpenTelemetry providers to the Fitz client's spans and metrics.
/// </summary>
public static class FitzInstrumentationExtensions
{
    // The name of the client's ActivitySource and Meter.
    const string InstrumentationName = "Cntryl.Fitz";

    /// <summary>Records the Fitz client's spans.</summary>
    /// <param name="builder">The tracer provider builder.</param>
    /// <returns><paramref name="builder"/>, for chaining.</returns>
    public static TracerProviderBuilder AddFitzInstrumentation(this TracerProviderBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddSource(InstrumentationName);
    }

    /// <summary>Records the Fitz client's metrics.</summary>
    /// <param name="builder">The meter provider builder.</param>
    /// <returns><paramref name="builder"/>, for chaining.</returns>
    public static MeterProviderBuilder AddFitzInstrumentation(this MeterProviderBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddMeter(InstrumentationName);
    }
}
