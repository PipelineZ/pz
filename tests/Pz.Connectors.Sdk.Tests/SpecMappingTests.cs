using Google.Protobuf.WellKnownTypes;
using Pz.Connectors.Protocol.V1;

namespace Pz.Connectors.Sdk.Tests;

/// <summary>The connector side of the wire: the token a host's `--full-refresh` discarded reaches the connector's
/// <see cref="Abstractions.DatasetSpec"/>, and a host that sends none (an older one) reads as none.</summary>
public sealed class SpecMappingTests
{
    [Fact]
    public void A_discarded_sync_state_reaches_the_connector()
    {
        var msg = new DatasetSpecMsg
        {
            Source = "src",
            Dataset = "ds",
            Options = new Struct(),
            ChangeCapture = true,
            DiscardedSyncState = "00000000016B3C48@pz_src_ds",
        };

        Assert.Equal("00000000016B3C48@pz_src_ds", SpecMapping.ToDatasetSpec(msg).DiscardedSyncState);
    }

    [Fact]
    public void A_message_without_a_discarded_sync_state_reads_none()
    {
        var msg = new DatasetSpecMsg { Source = "src", Dataset = "ds", Options = new Struct(), ChangeCapture = true };

        Assert.Null(SpecMapping.ToDatasetSpec(msg).DiscardedSyncState);
    }
}
