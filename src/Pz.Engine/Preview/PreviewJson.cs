using System.Text.Json;

namespace Pz.Engine.Preview;

/// <summary>The one writer of sampled cells, shared by <c>pz preview</c>, <c>pz staging query</c> and the MCP
/// data tools, so every surface prints a value the same way.</summary>
public static class PreviewJson
{
    /// <summary>The <c>rows</c> array: one array of cells per row, numbers and booleans as themselves, every
    /// other value a string.</summary>
    public static void WriteRows(Utf8JsonWriter json, IReadOnlyList<IReadOnlyList<PreviewCell>> rows)
    {
        json.WriteStartArray("rows");
        foreach (var row in rows)
        {
            json.WriteStartArray();
            foreach (var cell in row)
            {
                switch (cell.Kind)
                {
                    case PreviewCellKind.Null:
                        json.WriteNullValue();
                        break;
                    case PreviewCellKind.Number:
                        json.WriteRawValue(cell.Text!, skipInputValidation: false);
                        break;
                    case PreviewCellKind.Boolean:
                        json.WriteBooleanValue(cell.Text == "true");
                        break;
                    default:
                        json.WriteStringValue(cell.Text);
                        break;
                }
            }

            json.WriteEndArray();
        }

        json.WriteEndArray();
    }
}
