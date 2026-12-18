using System.Text;

namespace Pz.Contracts.Tests;

public sealed class EffectsHasherTests
{
    private static readonly ChangeEffectItem Sink = new()
    {
        Kind = "sink_write", NodeId = "b", Target = "lake/orders", Strategy = "merge", MergeKeys = ["id"],
    };

    private static readonly ChangeEffectItem Mark = new() { Kind = "watermark_advance", NodeId = "a", Target = "raw.orders" };

    [Fact]
    public void Hash_ignores_input_order_and_is_prefixed_hex()
    {
        var one = EffectsHasher.Hash([Sink, Mark]);
        var two = EffectsHasher.Hash([Mark, Sink]);
        Assert.Equal(one, two);
        Assert.StartsWith("sha256:", one, StringComparison.Ordinal);
        Assert.Equal(7 + 64, one.Length);
        Assert.Equal(one, one.ToLowerInvariant());
    }

    [Fact]
    public void Canonical_bytes_are_compact_ordered_and_pinned()
    {
        var text = Encoding.UTF8.GetString(EffectsHasher.Canonical([Sink, Mark]));
        Assert.Equal(
            "[{\"kind\":\"sink_write\",\"node_id\":\"b\",\"target\":\"lake/orders\",\"strategy\":\"merge\",\"merge_keys\":[\"id\"]}," +
            "{\"kind\":\"watermark_advance\",\"node_id\":\"a\",\"target\":\"raw.orders\"}]",
            text);
    }

    [Fact]
    public void Hash_moves_with_strategy_target_keys_and_kind()
    {
        var baseline = EffectsHasher.Hash([Sink]);
        Assert.NotEqual(baseline, EffectsHasher.Hash([Sink with { Strategy = "replace" }]));
        Assert.NotEqual(baseline, EffectsHasher.Hash([Sink with { Target = "lake/other" }]));
        Assert.NotEqual(baseline, EffectsHasher.Hash([Sink with { MergeKeys = ["id", "x"] }]));
        Assert.NotEqual(baseline, EffectsHasher.Hash([Sink with { Duplicates = "accept" }]));
        Assert.NotEqual(baseline, EffectsHasher.Hash([Sink with { NodeId = "c" }]));
    }

    [Fact]
    public void Matches_accepts_a_bare_digest_and_any_hex_case()
    {
        var hash = EffectsHasher.Hash([Sink]);
        Assert.True(EffectsHasher.Matches(hash, hash));
        Assert.True(EffectsHasher.Matches(hash[7..], hash));
        Assert.True(EffectsHasher.Matches(hash.ToUpperInvariant().Replace("SHA256:", "sha256:", StringComparison.Ordinal), hash));
        Assert.False(EffectsHasher.Matches("sha256:00", hash));
    }

    [Fact]
    public void ChangeEffectItem_has_no_member_outside_the_hashable_allowlist()
    {
        // A field added here moves every approval ever given; only content-addressed facts belong in it.
        var members = typeof(ChangeEffectItem).GetProperties().Select(p => p.Name).Order(StringComparer.Ordinal);
        Assert.Equal(["Duplicates", "Kind", "MergeKeys", "NodeId", "Strategy", "Target"], members);
    }
}
