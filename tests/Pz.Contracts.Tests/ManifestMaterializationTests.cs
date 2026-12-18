using System.Text;
using Pz.Contracts;

namespace Pz.Contracts.Tests;

public sealed class ManifestMaterializationTests
{
    [Fact]
    public void Materialization_round_trips_and_is_written_only_when_set()
    {
        var manifest = new Manifest
        {
            Nodes =
            [
                new ManifestNode { Id = "a", Kind = "pipeline", Name = "a", Materialization = "view" },
                new ManifestNode { Id = "b", Kind = "source_load", Name = "b" },
            ],
        };

        var text = Encoding.UTF8.GetString(ManifestJson.Write(manifest));

        WireShapeTests.AssertValid("manifest", text);
        Assert.Equal(1, text.Split("\"materialization\"").Length - 1);
        var read = ManifestJson.Read(text);
        Assert.Equal("view", read.Nodes[0].Materialization);
        Assert.Null(read.Nodes[1].Materialization);
        Assert.Equal(text, Encoding.UTF8.GetString(ManifestJson.Write(read)));
    }
}
