using Pz.Core.Model;
using Pz.Core.Validation;

namespace Pz.Core.Loading;

/// <summary>Parses the project's single <c>connections.yml</c>.
///
/// Three levels, deliberately. The CONNECTION holds credentials and per-instance limits. An ENTITY is a
/// thing in that place, named the way that place names it. A DIRECTION -- <c>read:</c> or <c>write:</c> --
/// holds how to move data that way. Direction nests inside the entity rather than splitting into
/// <c>reads:</c>/<c>writes:</c> maps at the connection level, so an entity that is written and later read
/// back appears once.
///
/// Connector config is FLAT, not nested under a <c>config:</c> key: connectors already publish
/// <c>ConnectionConfigSchema</c> as JSON Schema, so an unknown key is caught at validation tier 3 without
/// a nesting level to carry it. Everything at connection level that is not reserved is that config.
///
/// An unrecognized key at any level pz owns is an aggregated error, never silently skipped.</summary>
internal static class ConnectionsLoader
{
    internal const string FileName = "connections.yml";

    /// <summary>Keys pz owns at connection level. A connector whose <c>ConnectionConfigSchema</c> declares
    /// one of these is refused at validation tier 3 (PZ0345) -- it could never receive it.</summary>
    internal static readonly string[] ReservedKeys =
        ["connector", "entities", "max_concurrency", "rate_limit", "retry", "allow_unsigned_extensions",
            "description", "owner"];

    private static readonly string[] Directions = ["read", "write"];

    /// <summary>Keys an entity block holds besides its directions: intent, never options.</summary>
    private static readonly string[] EntityIntentKeys = ["description", "owner", "columns"];

    public static List<ConnectionDef> Load(string projectDir, IReadOnlyDictionary<string, string> env,
        List<PzError> errors, List<PzWarning> warnings)
    {
        var connections = new List<ConnectionDef>();
        var path = Path.Combine(projectDir, FileName);
        if (!ProjectFiles.Exists(path))
        {
            return connections;
        }

        Dictionary<string, object?> yaml;
        try
        {
            // ${VAR} references are interpolated (and a whole-value plain-scalar reference retyped by
            // its substituted shape) only under a connection's own flat config -- NOT under its
            // `entities:` subtree or any other reserved key, which InterpolateAtPath leaves untouched
            // (warning about a reference it finds there instead).
            yaml = YamlMapper.LoadFile(path, FileName,
                (text, _, segments) => InterpolateAtPath(text, segments, env, errors, warnings));
        }
        catch (PzConfigException ex)
        {
            errors.Add(ex.Error);
            return connections;
        }

        foreach (var (name, value) in yaml)
        {
            // Without this, a dbt-style `outputs:` block parses as a connection named "outputs" and the
            // error tells the author to ADD `connector:` to it -- the opposite of PZ0347's retirement.
            if (name == "outputs")
            {
                errors.Add(new PzError(PzErrorCode.RetiredOutputsBlock,
                    $"{FileName}: the 'outputs' block is retired -- there are no per-target output profiles.",
                    FileName, null,
                    "declare each place as a top-level connection instead"));
                continue;
            }

            // The connection name is interpolated raw (never folded, unlike an entity name) into
            // `src_<connection>__<entity>` -- a legal unquoted DuckDB identifier is the one thing that
            // check can't relax. "__" is refused on its own terms even for an otherwise-legal name: it
            // is the literal separator StagingName.ForSourceLoad splices in, so a connection named
            // e.g. `erp__mart` and one named `erp` reading a `mart__<entity>` dataset would stage to
            // the same relation.
            if (PzIdentifier.Problem(name) is { } nameProblem)
            {
                errors.Add(new PzError(PzErrorCode.InvalidIdentifierName,
                    $"{FileName}: connection name '{name}' {nameProblem}.", FileName, null,
                    $"rename the connection to '{PzIdentifier.Suggest(name)}'"));
                continue;
            }

            if (name.Contains("__", StringComparison.Ordinal))
            {
                errors.Add(new PzError(PzErrorCode.InvalidIdentifierName,
                    $"{FileName}: connection name '{name}' contains '__', the separator pz stages a " +
                    "read under (src_<connection>__<entity>) -- a connection name carrying it could " +
                    "collide with a different connection's staging relation.",
                    FileName, null,
                    $"rename the connection to '{name.Replace("__", "_", StringComparison.Ordinal)}'"));
                continue;
            }

            if (value is not Dictionary<string, object?> block)
            {
                errors.Add(new PzError(PzErrorCode.YamlShape,
                    $"{FileName}: connection '{name}' must be a mapping.", FileName, null,
                    $"{name}:\n  connector: <connector>"));
                continue;
            }

            if (ProjectLoader.TryGetString(block, "connector") is not { Length: > 0 } connector)
            {
                errors.Add(new PzError(PzErrorCode.YamlShape,
                    $"{FileName}: connection '{name}' is missing required field 'connector'.", FileName, null,
                    $"{name}:\n  connector: postgres"));
                continue;
            }

            // Already interpolated (and, for a whole-value plain scalar, retyped) by the LoadFile call
            // above -- connection config is the one place ${VAR} references are substituted.
            var config = block.Where(kv => !ReservedKeys.Contains(kv.Key, StringComparer.Ordinal))
                .ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);

            var (datasets, writes, intents) = LoadEntities(block, name, errors, warnings);
            var blocks = EntityBlocksOf(block, path);
            var where = $"connection '{name}'";

            connections.Add(new ConnectionDef(name, connector, config, datasets, FileName,
                ProjectLoader.ParseRetry(block, FileName, errors, $"connection '{name}' "),
                ProjectLoader.ParseMaxConcurrency(block, FileName, errors),
                ProjectLoader.ParseRateLimit(block, FileName, errors),
                ProjectLoader.ParseAllowUnsignedExtensions(block, FileName, name, errors))
            {
                EntityWrites = writes,
                Blocks = blocks,
                EntityIntents = intents,
                Description = IntentParser.Text(block, "description", where, FileName, errors),
                Owner = IntentParser.Text(block, "owner", where, FileName, errors),
            });
        }

        return connections;
    }

    /// <summary>The position of every <c>read:</c>/<c>write:</c> block under <c>entities:</c>; an entity the
    /// loader reached through a YAML alias has none.</summary>
    private static EntityBlocks EntityBlocksOf(Dictionary<string, object?> block, string path)
    {
        var found = new Dictionary<(string Entity, string Direction), EntityBlock>();
        var entities = ProjectLoader.GetDict(block, "entities");
        foreach (var (entity, value) in entities)
        {
            if (value is not Dictionary<string, object?> entityBlock ||
                !YamlPositions.TryGet(entities, entity, out var entityAt))
            {
                continue;
            }

            foreach (var direction in Directions)
            {
                if (!YamlPositions.TryGet(entityBlock, direction, out var at))
                {
                    continue;
                }

                var entries = new Dictionary<string, EntityEntry>(StringComparer.Ordinal);
                if (entityBlock[direction] is Dictionary<string, object?> options)
                {
                    foreach (var key in options.Keys)
                    {
                        if (YamlPositions.TryGet(options, key, out var entry))
                        {
                            entries[key] = new EntityEntry(entry.Key, entry.Value);
                        }
                    }
                }

                found[(entity, direction)] = new EntityBlock(at.Key, at.Value, entries, entityAt.Key,
                    entityBlock.Count == 1, entityBlock[direction] as Dictionary<string, object?>);
            }
        }

        return found.Count == 0 ? EntityBlocks.Empty : new EntityBlocks(found, ProjectFiles.ReadAllText(path));
    }

    private static (List<DatasetDef> Datasets, Dictionary<string, SinkWriteOptions> Writes,
        Dictionary<string, EntityIntent> Intents) LoadEntities(
        Dictionary<string, object?> block, string connectionName, List<PzError> errors, List<PzWarning> warnings)
    {
        var datasets = new List<DatasetDef>();
        var writes = new Dictionary<string, SinkWriteOptions>(StringComparer.Ordinal);
        var intents = new Dictionary<string, EntityIntent>(StringComparer.Ordinal);

        if (block.TryGetValue("entities", out var entitiesValue) && entitiesValue is not (null or ""))
        {
            if (entitiesValue is not Dictionary<string, object?>)
            {
                errors.Add(new PzError(PzErrorCode.YamlShape,
                    $"{FileName}: connection '{connectionName}' field 'entities' must be a mapping of " +
                    "entity name to read:/write:.",
                    FileName, null, "entities:\n    <entity>:\n      read: {}"));
                return (datasets, writes, intents);
            }
        }

        foreach (var (entity, value) in ProjectLoader.GetDict(block, "entities"))
        {
            var where = $"connection '{connectionName}' entity '{entity}'";
            if (EntityName.Problem(entity) is { } problem)
            {
                errors.Add(new PzError(PzErrorCode.EntityNameInvalid,
                    $"{FileName}: {where}: name {problem}.", FileName, null,
                    "name the entity exactly as the remote system spells it, e.g. 'dbo.orders'"));
                continue;
            }

            if (value is not Dictionary<string, object?> entityBlock || entityBlock.Count == 0)
            {
                errors.Add(new PzError(PzErrorCode.YamlShape,
                    $"{FileName}: {where} declares no direction.", FileName, null,
                    $"{entity}:\n    read:\n      <read options>\n    write:\n      strategy: 'merge'"));
                continue;
            }

            foreach (var unknown in entityBlock.Keys
                .Where(k => !Directions.Contains(k, StringComparer.Ordinal)
                    && !EntityIntentKeys.Contains(k, StringComparer.Ordinal))
                .OrderBy(k => k, StringComparer.Ordinal))
            {
                var nearMiss = NearMiss.Find([.. Directions, .. EntityIntentKeys], unknown);
                errors.Add(new PzError(PzErrorCode.YamlShape,
                    $"{FileName}: {where}: unknown key '{unknown}'" +
                    (nearMiss is null ? "" : $" -- did you mean '{nearMiss}'") + ".", FileName, null,
                    "an entity holds 'read:' and/or 'write:', and may document itself with " +
                    "'description:', 'owner:' and 'columns:'"));
            }

            var entityIntent = ParseEntityIntent(entityBlock, where, warnings, errors);
            if (!entityIntent.IsEmpty)
            {
                intents[entity] = entityIntent;
            }

            DatasetDef? readDataset = null;
            if (entityBlock.TryGetValue("read", out var read))
            {
                if (ReadDataset(read, entity, where, errors) is { } dataset)
                {
                    datasets.Add(dataset);
                    readDataset = dataset;
                }
            }

            WarnOnUnknownContractColumns(readDataset, entityIntent, where, warnings);

            if (entityBlock.TryGetValue("write", out var write))
            {
                if (WriteOptionsLoader.Parse(write, entity, where, errors) is { } options)
                {
                    writes[entity] = options;
                }
            }
        }

        return (datasets, writes, intents);
    }

    private static EntityIntent ParseEntityIntent(Dictionary<string, object?> entityBlock, string where,
        List<PzWarning> warnings, List<PzError> errors) =>
        new(IntentParser.Text(entityBlock, "description", where, FileName, errors),
            IntentParser.Text(entityBlock, "owner", where, FileName, errors),
            IntentParser.Columns(entityBlock, "columns", where, FileName,
                "columns:\n        - name: id\n          description: Order id\n        - name: email\n          pii: true",
                allowType: true, allowRedact: false, [], errors, warnings));

    /// <summary>PZ0404 for an entity-level <c>columns:</c> entry that names no column of the entity's declared
    /// <c>read: columns:</c> contract. Silent when there is no contract: nothing says what the columns are.</summary>
    private static void WarnOnUnknownContractColumns(DatasetDef? dataset, EntityIntent intent, string where,
        List<PzWarning> warnings)
    {
        if (dataset?.Columns is { Count: > 0 } contract)
        {
            warnings.AddRange(IntentChecks.UnknownColumns(intent.Columns, [.. contract.Keys], FileName, where));
        }
    }

    /// <summary>The <c>read:</c> block, mapped onto the <see cref="DatasetDef"/> every downstream stage
    /// already consumes. <c>columns</c>/<c>sync</c>/<c>retry</c> are lifted out by name; everything left
    /// is a connector read option.</summary>
    private static DatasetDef? ReadDataset(object? value, string entity, string where, List<PzError> errors)
    {
        // A bodyless `read:` parses as an empty scalar, not a null node -- and it is the common shape
        // for an entity that needs no read options at all.
        if (value is null or "")
        {
            return new DatasetDef(entity, new Dictionary<string, object?>(), null);
        }

        if (value is not Dictionary<string, object?> read)
        {
            errors.Add(new PzError(PzErrorCode.YamlShape,
                $"{FileName}: {where}: 'read' must be a mapping of options, or empty.", FileName, null,
                "read:\n      partitions: 4"));
            return null;
        }

        Dictionary<string, string>? columns = null;
        List<string> redacted = [];
        ColumnContract? parsedContract = null;
        // A bodyless `columns:` parses as an empty scalar, not a null node; both mean "no contract".
        if (read.TryGetValue("columns", out var columnsValue) && columnsValue is not (null or ""))
        {
            if (columnsValue is not Dictionary<string, object?> columnsYaml)
            {
                // Silently dropping a mistyped contract would flip the dataset to a contract-less
                // auto-detect read — a semantic change, not a cosmetic one.
                errors.Add(new PzError(PzErrorCode.YamlShape,
                    $"{FileName}: {where}: 'columns' must be a mapping of column name to type.",
                    FileName, null, "columns:\n          id: bigint"));
            }
            else if (ColumnContractParser.Parse(columnsYaml, where, FileName, errors) is { } contract)
            {
                columns = contract.Types;
                redacted = contract.Redacted;
                parsedContract = contract;
            }
        }

        if (ColumnContract.RefuseHandWritten(read.Keys, where, FileName) is { } handWritten)
        {
            errors.Add(handWritten);
        }

        if (read.TryGetValue("incremental", out var oldIncremental) && oldIncremental is not null)
        {
            var oldCursor = oldIncremental is Dictionary<string, object?> oi
                ? ProjectLoader.TryGetString(oi, "cursor")
                : null;
            errors.Add(new PzError(PzErrorCode.RetiredReadSurface,
                $"{FileName}: {where}: the 'incremental:' block was replaced by the unified 'sync:' block.",
                FileName, null,
                $"sync:\n          mode: incremental\n          cursor: {oldCursor ?? "<column>"}"));
        }

        // The entity name IS the object name. Reported once for the pair, so the hint can show the
        // whole joined name the key should become.
        var qualifier = ProjectLoader.TryGetString(read, "schema");
        var qualified = ProjectLoader.TryGetString(read, "table");
        if (qualifier is not null || qualified is not null)
        {
            var replacement = qualifier is null ? qualified! : $"{qualifier}.{qualified ?? entity}";
            errors.Add(new PzError(PzErrorCode.RetiredEntityQualifier,
                $"{FileName}: {where}: 'schema'/'table' are retired -- the entity name is the object name.",
                FileName, null,
                string.Equals(replacement, entity, StringComparison.Ordinal)
                    ? $"delete those keys -- the entity name '{entity}' already names the object"
                    : $"rename the entity to '{replacement}' and delete those keys"));
        }

        // Instance-level only: a misplaced key is loud, not a no-op.
        if (read.ContainsKey("rate_limit"))
        {
            errors.Add(new PzError(PzErrorCode.RateLimitConfigInvalid,
                $"{FileName}: {where}: 'rate_limit' is instance-level; declare it on the connection.",
                FileName, null, "move rate_limit up to the connection mapping"));
        }

        var options = read
            .Where(kv => kv.Key is not ("columns" or "incremental" or "retry" or "sync" or "rate_limit"
                or "schema" or "table" or "variant" or "profile" or ColumnContract.PointersOption))
            .ToDictionary(kv => kv.Key, kv => kv.Value);
        parsedContract?.AddPointersTo(options);

        return new DatasetDef(entity, options, columns,
            ProjectLoader.ParseSyncMode(read, entity, FileName, errors),
            ProjectLoader.ParseRetry(read, FileName, errors, $"{where} read "))
        {
            RedactedColumns = redacted,
            ColumnIntents = parsedContract?.Intents ?? [],
            Variant = ProjectLoader.ParseVariant(read, FileName, errors, $"{where} read "),
            Profile = ProjectLoader.ParseProfile(read, FileName, errors, $"{where} read "),
        };
    }

    /// <summary>The <see cref="YamlScalarInterpolator"/> for connections.yml: <paramref name="path"/> is
    /// <c>[connectionName, key, ...]</c>. A connection's own flat config (<c>path[1]</c> not reserved)
    /// is substituted normally; <c>entities:</c> and the other reserved keys are left untouched -- a
    /// reference under <c>entities:</c> gets a warning instead, since that subtree is never
    /// interpolated.</summary>
    private static string InterpolateAtPath(string text, IReadOnlyList<string> path,
        IReadOnlyDictionary<string, string> env, List<PzError> errors, List<PzWarning> warnings)
    {
        if (path.Count < 2)
        {
            return text; // the connection name itself, or shallower -- never a config value
        }

        if (string.Equals(path[1], "entities", StringComparison.Ordinal))
        {
            if (EnvInterpolator.ContainsReference(text))
            {
                warnings.Add(new PzWarning(PzErrorCode.EnvRefNotInterpolatedInEntity,
                    $"{FileName}: connection '{path[0]}' entity option '{string.Join('.', path.Skip(2))}' " +
                    $"is '{text}' -- entities: options are never interpolated, so this reaches the " +
                    "connector as literal, un-substituted text.",
                    FileName, null,
                    "move the value to the connection's own top-level config, where ${VAR} IS substituted"));
            }

            return text;
        }

        return ReservedKeys.Contains(path[1], StringComparer.Ordinal)
            ? text
            : EnvInterpolator.Interpolate(text, env, FileName, errors);
    }
}
