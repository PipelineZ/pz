using Pz.Engine.Execution;
using Pz.PackageManagement.Hosting;

namespace Pz.Cli.Tests;

/// <summary>Pz.Engine recognises the connector host's exception by type name, because it cannot reference
/// Pz.PackageManagement. This project sees both, so it is where a rename of that type fails loudly instead of
/// quietly reclassifying every host failure as <c>engine</c>.</summary>
public sealed class FailureClassHostTests
{
    [Fact]
    public void A_connector_host_exception_classifies_as_connector_host()
    {
        var ex = new ConnectorHostException(Pz.Core.Validation.PzErrorCode.ProtocolMismatch, "the connector process exited during the handshake");

        Assert.Equal(FailureClass.ConnectorHost, FailureClass.Classify(ex));
    }

    [Fact]
    public void A_wrapped_connector_host_exception_still_classifies_as_connector_host()
    {
        var ex = new InvalidOperationException("wrapper",
            new ConnectorHostException(Pz.Core.Validation.PzErrorCode.ProtocolMismatch, "the connector process exited during the handshake"));

        Assert.Equal(FailureClass.ConnectorHost, FailureClass.Classify(ex));
    }
}
