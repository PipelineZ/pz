namespace Pz.Engine.State;

/// <summary>An <see cref="IKeyedStateStore{T}"/> that reads through to <paramref name="inner"/> and drops every
/// write. A run that must leave state as it found it (`pz test`) still compares against what is stored, so a
/// check can fail on drift, but records nothing: a first sight seeds no baseline.</summary>
public sealed class ReadOnlyKeyedStateStore<T>(IKeyedStateStore<T> inner) : IKeyedStateStore<T> where T : class
{
    public T? Get(string key, Action<string>? notice = null) => inner.Get(key, notice);

    public IReadOnlyList<KeyValuePair<string, T>>? ListAll(Action<string>? notice = null) => inner.ListAll(notice);

    public void Set(string key, T value)
    {
    }

    public void Remove(string key)
    {
    }
}
