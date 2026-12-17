using System.Buffers;
using System.Text;
using System.Text.Json;

namespace Pz.Contracts.Tests;

public sealed class PreviewJsonTests
{
    private static string Write(IReadOnlyList<IReadOnlyList<PreviewCell>> rows)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            PreviewJson.WriteRows(json, rows);
            json.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    [Fact]
    public void Rows_write_numbers_and_booleans_as_themselves_and_the_rest_as_strings()
    {
        var json = Write(
        [
            [new PreviewCell(PreviewCellKind.Number, "42"), new PreviewCell(PreviewCellKind.Boolean, "true"),
             new PreviewCell(PreviewCellKind.Text, "ab"), new PreviewCell(PreviewCellKind.Null, null)],
            [new PreviewCell(PreviewCellKind.Number, "-1.5e3"), new PreviewCell(PreviewCellKind.Boolean, "false"),
             new PreviewCell(PreviewCellKind.Text, ""), new PreviewCell(PreviewCellKind.Null, null)],
        ]);

        Assert.Equal("{\"rows\":[[42,true,\"ab\",null],[-1.5e3,false,\"\",null]]}", json);
    }

    [Fact]
    public void No_rows_write_an_empty_array() => Assert.Equal("{\"rows\":[]}", Write([]));
}
