using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;

namespace MqttZero.Client;

/// <summary>
/// 客户端 TLS 参数。
/// </summary>
public sealed class MqttZeroClientTlsOptions
{
    /// <summary>
    /// 获取或设置 TLS 目标主机名；为空时取端点主机名。
    /// </summary>
    public string? TargetHost { get; set; }

    /// <summary>
    /// 获取或设置启用的 TLS 协议版本；仅 mqtts 生效。
    /// </summary>
    public SslProtocols? EnabledSslProtocols { get; set; }

    /// <summary>
    /// 获取或设置客户端证书集合。
    /// </summary>
    public X509CertificateCollection? ClientCertificates { get; set; }

    /// <summary>
    /// 获取或设置远程证书校验回调。
    /// </summary>
    public RemoteCertificateValidationCallback? RemoteCertificateValidationCallback { get; set; }
}
