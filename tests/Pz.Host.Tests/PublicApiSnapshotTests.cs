using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;

namespace Pz.Host.Tests;

/// <summary>The public surface of the two published packages, compared exactly with a checked-in text file. A
/// consumer (px, an agent host) binds to this surface, so a change to it must be a visible, reviewed diff in
/// <c>ApiSnapshots/</c>, never a side effect. Pz.Host's carried assemblies are not part of the contract and are not
/// dumped; the Host types that expose them in a signature show up here as the type names they are.</summary>
public sealed class PublicApiSnapshotTests
{
    private const string UpdateVariable = "PZ_UPDATE_API_SNAPSHOTS";

    [Fact]
    public void Pz_Host_public_surface_matches_the_snapshot() => Verify(typeof(PzHost).Assembly, "Pz.Host.api.txt");

    [Fact]
    public void Pz_Contracts_public_surface_matches_the_snapshot() =>
        Verify(typeof(Pz.Contracts.ContractSchemas).Assembly, "Pz.Contracts.api.txt");

    private static void Verify(Assembly assembly, string file, [CallerFilePath] string thisFile = "")
    {
        var path = Path.Combine(Path.GetDirectoryName(thisFile)!, "ApiSnapshots", file);
        var actual = Dump(assembly);
        if (Environment.GetEnvironmentVariable(UpdateVariable) == "1")
        {
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            File.WriteAllText(path, actual, new UTF8Encoding(false));
            return;
        }

        var expected = File.Exists(path) ? File.ReadAllText(path) : "";
        Assert.True(
            expected == actual,
            $"The public API of {assembly.GetName().Name} changed. If that is intended, regenerate the snapshot with " +
            $"`{UpdateVariable}=1 dotnet test tests/Pz.Host.Tests -c Release --filter FullyQualifiedName~PublicApiSnapshotTests` " +
            $"and commit {Path.GetRelativePath(Directory.GetCurrentDirectory(), path)} so the surface change is reviewed.\n" +
            $"--- expected ---\n{expected}\n--- actual ---\n{actual}");
    }

    private static string Dump(Assembly assembly)
    {
        var sb = new StringBuilder();
        foreach (var type in assembly.GetTypes()
                     .Where(t => (t.IsPublic || t.IsNestedPublic) && !IsCompilerGenerated(t))
                     .OrderBy(t => t.FullName, StringComparer.Ordinal))
        {
            sb.Append(TypeHeader(type)).Append('\n');
            var members = new List<string>();
            const BindingFlags flags = BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public |
                                       BindingFlags.NonPublic | BindingFlags.DeclaredOnly;
            foreach (var m in type.GetMembers(flags))
            {
                if (m is Type || IsHidden(m)) continue;
                var line = Member(m);
                if (line is not null) members.Add(line);
            }

            foreach (var line in members.Distinct().OrderBy(l => l, StringComparer.Ordinal)) sb.Append("  ").Append(line).Append('\n');
        }

        return sb.ToString();
    }

    private static bool IsCompilerGenerated(Type t) => t.GetCustomAttribute<CompilerGeneratedAttribute>() is not null;

    private static bool IsHidden(MemberInfo m) =>
        m.Name.Contains('<') || m.GetCustomAttribute<CompilerGeneratedAttribute>() is not null && m is not MethodBase { IsPublic: true };

    private static string TypeHeader(Type t)
    {
        var kind = t.IsEnum ? "enum" : t.IsInterface ? "interface" : t.IsValueType ? "struct" :
            t.IsSealed && t.IsAbstract ? "static class" : t.IsAbstract ? "abstract class" : t.IsSealed ? "sealed class" : "class";
        var bases = new List<string>();
        if (t.BaseType is { } b && b != typeof(object) && b != typeof(ValueType) && b != typeof(Enum)) bases.Add(Name(b));
        bases.AddRange(t.GetInterfaces().Select(Name).OrderBy(n => n, StringComparer.Ordinal));
        var experimental = t.GetCustomAttributes().Any(a => a.GetType().Name == "ExperimentalAttribute") ? "[Experimental] " : "";
        return $"{experimental}{kind} {Name(t)}{(bases.Count > 0 ? " : " + string.Join(", ", bases) : "")}";
    }

    private static string? Member(MemberInfo m)
    {
        switch (m)
        {
            case ConstructorInfo c when c.IsPublic || c.IsFamily || c.IsFamilyOrAssembly:
                return $"ctor({Params(c)})";
            case MethodInfo mi when (mi.IsPublic || mi.IsFamily || mi.IsFamilyOrAssembly) && !mi.IsSpecialName:
                return $"{Access(mi)}{(mi.IsStatic ? "static " : mi.IsAbstract ? "abstract " : mi.IsVirtual && !mi.IsFinal ? "virtual " : "")}" +
                       $"{Name(mi.ReturnType)} {mi.Name}{Generic(mi)}({Params(mi)})";
            case PropertyInfo p:
            {
                var get = p.GetMethod is { } g && (g.IsPublic || g.IsFamily || g.IsFamilyOrAssembly) ? "get; " : "";
                var set = p.SetMethod is { } s && (s.IsPublic || s.IsFamily || s.IsFamilyOrAssembly) ? (IsInitOnly(s) ? "init; " : "set; ") : "";
                if (get == "" && set == "") return null;
                var any = p.GetMethod ?? p.SetMethod!;
                return $"{Access(any)}{(any.IsStatic ? "static " : "")}property {Name(p.PropertyType)} {p.Name} {{ {get}{set}}}";
            }
            case FieldInfo f when (f.IsPublic || f.IsFamily || f.IsFamilyOrAssembly) && !(f.DeclaringType!.IsEnum && !f.IsLiteral):
                return f.DeclaringType!.IsEnum ? $"{f.Name} = {Convert.ToInt64(f.GetRawConstantValue())}"
                    : $"{Access(f)}{(f.IsStatic ? "static " : "")}field {Name(f.FieldType)} {f.Name}";
            case EventInfo e:
                return $"event {Name(e.EventHandlerType!)} {e.Name}";
            default:
                return null;
        }
    }

    private static bool IsInitOnly(MethodInfo setter) =>
        setter.ReturnParameter.GetRequiredCustomModifiers().Any(t => t.FullName == "System.Runtime.CompilerServices.IsExternalInit");

    private static string Access(MethodBase m) => m.IsPublic ? "" : "protected ";
    private static string Access(FieldInfo f) => f.IsPublic ? "" : "protected ";

    private static string Generic(MethodInfo m) =>
        m.IsGenericMethodDefinition ? "<" + string.Join(", ", m.GetGenericArguments().Select(a => a.Name)) + ">" : "";

    private static string Params(MethodBase m) =>
        string.Join(", ", m.GetParameters().Select(p => $"{Name(p.ParameterType)} {p.Name}{(p.HasDefaultValue ? " = " + DefaultText(p) : "")}"));

    private static string DefaultText(ParameterInfo p) => p.DefaultValue switch
    {
        null => "null",
        string s => "\"" + s + "\"",
        bool b => b ? "true" : "false",
        var v => Convert.ToString(v, System.Globalization.CultureInfo.InvariantCulture) ?? "?",
    };

    private static string Name(Type t)
    {
        if (t.IsGenericParameter) return t.Name;
        if (t.IsArray) return Name(t.GetElementType()!) + "[]";
        if (t.IsByRef) return "ref " + Name(t.GetElementType()!);
        if (Nullable.GetUnderlyingType(t) is { } u) return Name(u) + "?";
        var name = (t.FullName ?? t.Name).Replace('+', '.');
        if (!t.IsGenericType) return name;
        var tick = name.IndexOf('`');
        var bare = tick < 0 ? name : name[..tick];
        return bare + "<" + string.Join(", ", t.GetGenericArguments().Select(Name)) + ">";
    }
}
