using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 已注册客户端的描述表。
/// </summary>
internal sealed class MqttZeroClientRegistry
{
    private readonly object _gate = new();
    private readonly Dictionary<string, MqttZeroClientDescriptor> _descriptors = new(StringComparer.Ordinal);

    /// <summary>
    /// 获取已注册的客户端名。
    /// </summary>
    public IReadOnlyCollection<string> Names
    {
        get
        {
            lock (_gate)
            {
                return new List<string>(_descriptors.Keys);
            }
        }
    }

    /// <summary>
    /// 判断名字是否已注册。
    /// </summary>
    public bool Contains(string name)
    {
        lock (_gate)
        {
            return _descriptors.ContainsKey(name);
        }
    }

    /// <summary>
    /// 尝试获取客户端描述。
    /// </summary>
    public bool TryGet(
        string name,
        [NotNullWhen(true)] out MqttZeroClientDescriptor? descriptor)
    {
        lock (_gate)
        {
            return _descriptors.TryGetValue(name, out descriptor);
        }
    }

    /// <summary>
    /// 获取或创建客户端描述。
    /// </summary>
    public MqttZeroClientDescriptor GetOrAdd(string name)
    {
        lock (_gate)
        {
            if (!_descriptors.TryGetValue(
                name,
                out MqttZeroClientDescriptor? descriptor))
            {
                descriptor = new MqttZeroClientDescriptor { Name = name };
                _descriptors[name] = descriptor;
            }

            return descriptor;
        }
    }
}
