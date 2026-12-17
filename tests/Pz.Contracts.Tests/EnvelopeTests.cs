using System.Buffers;
using System.Text;
using System.Text.Json;

namespace Pz.Contracts.Tests;

public sealed class EnvelopeTests
{
    private static void WriteResult(Utf8JsonWriter w)
    {
        w.WriteStartObject("result");
        w.WriteNumber("nodes", 3);
        w.WriteEndObject();
    }

    [Fact]
    public void Ok_without_result_is_bare()
    {
        Assert.Equal("{\"ok\":true}", Envelope.Ok());
    }

    [Fact]
    public void Ok_with_result_and_applied_keeps_field_order()
    {
        Assert.Equal("{\"ok\":true,\"applied\":true,\"result\":{\"nodes\":3}}", Envelope.Ok(WriteResult, applied: true));
        Assert.Equal("{\"ok\":true,\"applied\":false}", Envelope.Ok(applied: false));
    }

    [Fact]
    public void Errors_write_every_field_in_fixed_order()
    {
        var json = Envelope.Errors([new("PZ0101", "Malformed YAML", "connections.yml", 12, "fix the YAML")]);
        Assert.Equal(
            "{\"ok\":false,\"errors\":[{\"code\":\"PZ0101\",\"message\":\"Malformed YAML\"," +
            "\"file\":\"connections.yml\",\"line\":12,\"next_step\":\"fix the YAML\"}]}",
            json);
    }

    [Fact]
    public void Errors_omit_absent_file_and_line()
    {
        var json = Envelope.Errors([new("PZ0200", "boom", null, null, "fix it")]);
        Assert.Equal("{\"ok\":false,\"errors\":[{\"code\":\"PZ0200\",\"message\":\"boom\",\"next_step\":\"fix it\"}]}", json);
    }

    [Fact]
    public void Errors_carry_applied_and_result_after_the_errors()
    {
        var json = Envelope.Errors([new("PZ0200", "boom", null, 7, "fix it")], applied: true, writeResult: WriteResult);
        Assert.Equal(
            "{\"ok\":false,\"applied\":true,\"errors\":[{\"code\":\"PZ0200\",\"message\":\"boom\",\"line\":7," +
            "\"next_step\":\"fix it\"}],\"result\":{\"nodes\":3}}",
            json);
    }

    [Fact]
    public void Warnings_write_hint_only_when_present()
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            DiagnosticsJson.WriteWarnings(json,
            [
                new Diagnostic("PZ0900", "note", null, null, null),
                new Diagnostic("PZ0901", "careful", "a.sql", 3, "do this"),
            ]);
            json.WriteEndObject();
        }

        Assert.Equal(
            "{\"warnings\":[{\"code\":\"PZ0900\",\"message\":\"note\"}," +
            "{\"code\":\"PZ0901\",\"message\":\"careful\",\"file\":\"a.sql\",\"line\":3,\"hint\":\"do this\"}]}",
            Encoding.UTF8.GetString(buffer.WrittenSpan));
    }
}
