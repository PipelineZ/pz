namespace Pz.Engine.Preview;

/// <summary>The bounds of <c>pz preview</c>, shared by the CLI verb and the MCP tool.</summary>
public static class PreviewLimits
{
    public const int DefaultLimit = 50;
    public const int MaxLimit = 500;
    public const int DefaultSlice = 1000;
    public const int MaxSlice = 100_000;
}
