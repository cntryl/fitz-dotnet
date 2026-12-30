namespace Cntryl.Fitz.Core.Tests.Unit;

static class TestErrorEnvelope
{
    public static uint Fields(uint code)
    {
        var category = code % 1000;
        var errorClass = category <= 10 ? category : 0;
        var effect = category is 6 or 7 ? 1u : 0u;
        return ((uint)checked((ushort)code) << 16) | (errorClass << 8) | effect;
    }
}
