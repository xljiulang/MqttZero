using MqttZero.Server.Broker;
using MqttZero.Server.Clients;
using System.IO.Pipelines;
using System.Reflection;
using System.Xml.Linq;

namespace MqttZero.Tests.Architecture;

public sealed class AspNetCoreBoundaryTests
{
    [Theory]
    [InlineData("MqttZero")]
    [InlineData("MqttZero.Server")]
    public void LowerLayerProjectsDoNotGrantInternalsToAspNetCore(
        string projectName)
    {
        string repositoryRoot = FindRepositoryRoot();
        string projectPath = Path.Combine(
            repositoryRoot,
            "src",
            projectName,
            $"{projectName}.csproj");
        XDocument project = XDocument.Load(projectPath);
        XNamespace ns = project.Root!.Name.Namespace;
        string[] friends = project
            .Descendants(ns + "InternalsVisibleTo")
            .Select(static element =>
                (string?)element.Attribute("Include") ?? string.Empty)
            .ToArray();

        Assert.DoesNotContain(
            "MqttZero.AspNetCore",
            friends,
            StringComparer.Ordinal);
    }

    [Fact]
    public void TransportConnectionExposesDiagnosticTimestamp()
    {
        MqttZeroTransportConnection transport = new()
        {
            Input = PipeReader.Create(Stream.Null),
            Output = PipeWriter.Create(Stream.Null),
            AcceptedTimestampTicks = 123
        };

        PropertyInfo? property = typeof(MqttZeroTransportConnection)
            .GetProperty(
                nameof(MqttZeroTransportConnection.AcceptedTimestampTicks),
                BindingFlags.Instance | BindingFlags.Public);
        Assert.NotNull(property);
        Assert.Equal(123, transport.AcceptedTimestampTicks);
        Assert.NotNull(property.SetMethod);
        Assert.True(property.SetMethod.IsPublic);
    }

    [Fact]
    public void BrokerDiagnosticsExposeStableSwitchName()
    {
        Assert.Equal(
            "MqttZero.FanoutDiagnostics",
            MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName);
    }

    private static string FindRepositoryRoot()
    {
        DirectoryInfo? directory = new(AppContext.BaseDirectory);
        while (directory != null)
        {
            if (File.Exists(Path.Combine(
                directory.FullName,
                "MqttZero.slnx")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        throw new InvalidOperationException(
            "Could not locate the repository root.");
    }
}
