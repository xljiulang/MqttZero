using MqttZero.Server;
using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Routing;
using MqttZero.Server.Sessions;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using System.Text.RegularExpressions;

using MqttZero.Server.Memory;

namespace MqttZero.Tests
{
    public sealed class SourceConventionTests
    {
        private static readonly HashSet<string> AllowedCommonRootSources =
            new(StringComparer.OrdinalIgnoreCase)
            {
                "MqttZeroPayloadOwner.cs",
                "MqttZeroPayloadOwnerFactory.cs",
                "MqttZeroPublishMessage.cs",
                "MqttZeroOptionValidation.cs",
                "MqttZeroTransportKind.cs"
            };

        private static readonly Dictionary<string, string> ProjectRootNamespaces =
            new(StringComparer.OrdinalIgnoreCase)
            {
                ["src/MqttZero"] = "MqttZero",
                ["src/MqttZero.Client"] = "MqttZero.Client",
                ["src/MqttZero.Server"] = "MqttZero.Server",
                ["src/MqttZero.AspNetCore"] = "MqttZero.AspNetCore",
                ["src/MqttZero.AspNetCore.Dashboard"] = "MqttZero.AspNetCore.Dashboard",
                ["tests/MqttZero.Tests"] = "MqttZero.Tests",
                ["tests/MqttZero.Client.Tests"] = "MqttZero.Client.Tests",
                ["tests/MqttZero.Dashboard.Tests"] = "MqttZero.Dashboard.Tests",
                ["benchmarks/MqttZero.Benchmarks"] = "MqttZero.Benchmarks",
                ["samples/MqttZero.Sample"] = "MqttZero.Sample",
                ["samples/MqttZero.Client.Sample"] = "MqttZero.Client.Sample"
            };

        private static readonly HashSet<string> NamespaceOptionalFiles =
            new(StringComparer.OrdinalIgnoreCase)
            {
                "Program.cs",
                "GlobalUsings.cs",
                "TestAssembly.cs"
            };

        private static readonly HashSet<string> AllowedTestRootSources =
            new(StringComparer.OrdinalIgnoreCase)
            {
                "OptionsTests.cs",
                "PayloadOwnerTests.cs",
                "PublicApiSurfaceTests.cs",
                "RetainedLeaseTests.cs",
                "SourceConventionTests.cs",
                "SourceDocumentationTests.cs",
                "SourceLayoutTests.cs",
                "TestAssembly.cs",
                "TopicAliasAllocationTests.cs"
            };

        [Fact]
        public void SourceFilesFollowTeamConventions()
        {
            string repositoryRoot = FindRepositoryRoot();
            string[] sourceFiles = Directory.EnumerateFiles(
                    repositoryRoot,
                    "*.cs",
                    SearchOption.AllDirectories)
                .Where(static path => !IsGeneratedPath(path))
                .ToArray();
            List<string> violations = [];

            foreach (string path in sourceFiles)
            {
                string text = File.ReadAllText(path);
                CheckLineEndings(path, text, violations);

                SyntaxTree tree = CSharpSyntaxTree.ParseText(
                    text,
                    path: path,
                    cancellationToken: TestContext.Current.CancellationToken);
                CompilationUnitSyntax root = tree.GetCompilationUnitRoot(
                    TestContext.Current.CancellationToken);
                IEnumerable<BaseTypeDeclarationSyntax> topLevelTypes = root
                    .DescendantNodes()
                    .OfType<BaseTypeDeclarationSyntax>()
                    .Where(static type => type.Parent is CompilationUnitSyntax or BaseNamespaceDeclarationSyntax);
                if (topLevelTypes.Count() > 1)
                {
                    violations.Add($"{path}: contains more than one top-level type.");
                }

                CheckBodies(path, root, violations);
            }

            Assert.True(
                violations.Count == 0,
                string.Join(Environment.NewLine, violations));
        }

        private static readonly HashSet<string> NullForgivingExceptions =
            new(StringComparer.Ordinal)
            {
                "MqttZeroBrokerClientConnection.ClientInfo",
                "MqttZeroBrokerClientConnection.ConnectedClient"
            };

        [Fact]
        public void SourceRejectsNullForgivingOperators()
        {
            string repositoryRoot = FindRepositoryRoot();
            string sourceRoot = Path.Combine(repositoryRoot, "src");
            List<string> violations = [];
            foreach (string path in Directory.EnumerateFiles(
                sourceRoot,
                "*.cs",
                SearchOption.AllDirectories))
            {
                if (IsGeneratedPath(path))
                {
                    continue;
                }

                string text = File.ReadAllText(path);
                SyntaxTree tree = CSharpSyntaxTree.ParseText(
                    text,
                    path: path,
                    cancellationToken: TestContext.Current.CancellationToken);
                foreach (PostfixUnaryExpressionSyntax expression in tree
                    .GetCompilationUnitRoot(
                        TestContext.Current.CancellationToken)
                    .DescendantNodes()
                    .OfType<PostfixUnaryExpressionSyntax>())
                {
                    if (expression.IsKind(
                        SyntaxKind.SuppressNullableWarningExpression))
                    {
                        string parentText = expression.Parent?.ToString() ?? string.Empty;
                        if (parentText.Length == 0 ||
                            (parentText.EndsWith("= null!", StringComparison.Ordinal) &&
                                IsTwoPhaseConnectionProperty(path, expression)))
                        {
                            continue;
                        }

                        int line = expression.GetLocation()
                            .GetLineSpan()
                            .StartLinePosition.Line + 1;
                        violations.Add($"{path}:{line}: null forgiving operator.");
                    }
                }
            }

            Assert.True(
                violations.Count == 0,
                string.Join(Environment.NewLine, violations.Take(20)));
        }

        private static bool IsTwoPhaseConnectionProperty(
            string path,
            PostfixUnaryExpressionSyntax expression)
        {
            if (!path.EndsWith(
                "MqttZeroBrokerClientConnection.cs",
                StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }

            SyntaxNode? node = expression.Parent;
            while (node != null && node is not PropertyDeclarationSyntax)
            {
                node = node.Parent;
            }

            if (node is not PropertyDeclarationSyntax property)
            {
                return false;
            }

            return NullForgivingExceptions.Contains(
                $"MqttZeroBrokerClientConnection.{property.Identifier.ValueText}");
        }

        [Fact]
        public void NullForgivingDetectorRejectsSample()
        {
            const string source = """
                internal sealed class Sample
                {
                    public string Value { get; set; } = null!;
                }
                """;
            SyntaxTree tree = CSharpSyntaxTree.ParseText(
                source,
                cancellationToken: TestContext.Current.CancellationToken);
            int count = tree
                .GetCompilationUnitRoot(
                    TestContext.Current.CancellationToken)
                .DescendantNodes()
                .OfType<PostfixUnaryExpressionSyntax>()
                .Count(static expression => expression.IsKind(
                    SyntaxKind.SuppressNullableWarningExpression));
            Assert.Equal(1, count);
        }

        [Fact]
        public void MessagePathsDoNotUseSharedPoolsDirectly()
        {
            string repositoryRoot = FindRepositoryRoot();
            string[] roots =
            [
                Path.Combine(repositoryRoot, "src", "MqttZero.Server"),
                Path.Combine(repositoryRoot, "src", "MqttZero.Client"),
                Path.Combine(repositoryRoot, "src", "MqttZero", "IO"),
                Path.Combine(repositoryRoot, "src", "MqttZero", "Memory")
            ];
            HashSet<string> allowedFiles = new(
                StringComparer.OrdinalIgnoreCase)
            {
                "MqttZeroBrokerExtensions.cs",
                "MqttZeroClientExtensions.cs",
                "MqttZeroDefaultArrayPoolFactory.cs",
                "MqttZeroPayloadOwnerFactory.cs"
            };
            string[] offenders = roots
                .SelectMany(root => Directory.EnumerateFiles(
                    root,
                    "*.cs",
                    SearchOption.AllDirectories))
                .Where(path => !IsGeneratedPath(path))
                .Where(path => !allowedFiles.Contains(Path.GetFileName(path)))
                .Where(path =>
                {
                    string text = File.ReadAllText(path);
                    return text.Contains(
                            "ArrayPool<byte>.Shared",
                            StringComparison.Ordinal) ||
                        text.Contains(
                            "MemoryPool<byte>.Shared",
                            StringComparison.Ordinal);
                })
                .Select(Path.GetFileName)
                .Order(StringComparer.Ordinal)
                .ToArray()!;

            Assert.True(
                offenders.Length == 0,
                "Message paths must use the configured array pool: " +
                string.Join(", ", offenders));
        }

        [Fact]
        public void CommonProjectRootContainsOnlyApprovedSharedTypes()
        {
            string repositoryRoot = FindRepositoryRoot();
            string commonProject = Path.Combine(
                repositoryRoot,
                "src",
                "MqttZero");
            string[] unexpected = Directory
                .EnumerateFiles(commonProject, "*.cs", SearchOption.TopDirectoryOnly)
                .Select(Path.GetFileName)
                .Where(static name =>
                    name != null &&
                    !AllowedCommonRootSources.Contains(name))
                .Order(StringComparer.Ordinal)
                .ToArray()!;

            Assert.True(
                unexpected.Length == 0,
                "Move these shared sources into responsibility folders: " +
                string.Join(", ", unexpected));
        }

        [Fact]
        public void SourceNamespacesMatchProjectDirectories()
        {
            string repositoryRoot = FindRepositoryRoot();
            List<string> violations = [];
            foreach (KeyValuePair<string, string> project in ProjectRootNamespaces)
            {
                string projectDirectory = Path.Combine(
                    repositoryRoot,
                    project.Key.Replace('/', Path.DirectorySeparatorChar));
                foreach (string path in Directory.EnumerateFiles(
                    projectDirectory,
                    "*.cs",
                    SearchOption.AllDirectories))
                {
                    if (IsGeneratedPath(path))
                    {
                        continue;
                    }

                    string text = File.ReadAllText(path);
                    CompilationUnitSyntax root = CSharpSyntaxTree.ParseText(
                        text,
                        path: path,
                        cancellationToken: TestContext.Current.CancellationToken)
                        .GetCompilationUnitRoot(TestContext.Current.CancellationToken);
                    string? actualNamespace = root.Members
                        .OfType<BaseNamespaceDeclarationSyntax>()
                        .Select(static declaration => declaration.Name.ToString())
                        .FirstOrDefault();
                    if (actualNamespace == null &&
                        NamespaceOptionalFiles.Contains(Path.GetFileName(path)))
                    {
                        continue;
                    }

                    string relativeDirectory = Path.GetRelativePath(
                        projectDirectory,
                        Path.GetDirectoryName(path)!);
                    string expectedNamespace = project.Value;
                    if (relativeDirectory != ".")
                    {
                        string namespaceSuffix = relativeDirectory
                            .Replace(Path.DirectorySeparatorChar, '.')
                            .Replace(Path.AltDirectorySeparatorChar, '.');
                        expectedNamespace += "." + namespaceSuffix;
                    }

                    if (!string.Equals(
                        actualNamespace,
                        expectedNamespace,
                        StringComparison.Ordinal))
                    {
                        violations.Add(
                            $"{path}: expected namespace '{expectedNamespace}', " +
                            $"found '{actualNamespace ?? "<none>"}'.");
                    }
                }
            }

            Assert.True(
                violations.Count == 0,
                string.Join(Environment.NewLine, violations));
        }

        [Fact]
        public void TestProjectRootContainsOnlyApprovedSmallTests()
        {
            string repositoryRoot = FindRepositoryRoot();
            string testProject = Path.Combine(
                repositoryRoot,
                "tests",
                "MqttZero.Tests");
            string[] unexpected = Directory
                .EnumerateFiles(testProject, "*.cs", SearchOption.TopDirectoryOnly)
                .Select(Path.GetFileName)
                .Where(static name =>
                    name != null &&
                    !AllowedTestRootSources.Contains(name))
                .Order(StringComparer.Ordinal)
                .ToArray()!;

            Assert.True(
                unexpected.Length == 0,
                "Move these test sources into domain folders: " +
                string.Join(", ", unexpected));
        }

        [Fact]
        public void CommonProjectDocumentationHasNoPlaceholders()
        {
            string repositoryRoot = FindRepositoryRoot();
            string[] sourceFiles = Directory
                .EnumerateFiles(
                    Path.Combine(repositoryRoot, "src", "MqttZero"),
                    "*.cs",
                    SearchOption.AllDirectories)
                .Where(static path => !IsGeneratedPath(path))
                .ToArray();
            Regex placeholderParameter = new(
                "^\\s*/// <param name=\"[A-Za-z][A-Za-z0-9]*\">对应的 ");
            Regex placeholderReturn = new(
                "^\\s*/// <returns>对应的结果。</returns>\\s*$");
            Regex placeholderValue = new(
                "^\\s*/// [A-Za-z][A-Za-z0-9_.]* 的值。\\s*$");
            List<string> violations = [];
            foreach (string path in sourceFiles)
            {
                string[] lines = File.ReadAllLines(path);
                for (int index = 0; index < lines.Length; index++)
                {
                    string line = lines[index];
                    if (placeholderParameter.IsMatch(line) ||
                        placeholderReturn.IsMatch(line) ||
                        placeholderValue.IsMatch(line))
                    {
                        violations.Add($"{path}:{index + 1}: {line.Trim()}");
                    }
                }
            }

            Assert.True(
                violations.Count == 0,
                "Replace placeholder member documentation with real descriptions: " +
                Environment.NewLine +
                string.Join(Environment.NewLine, violations));
        }

        [Fact]
        public void PublishPropertyTransformerDoesNotRentPooledBuffers()
        {
            string repositoryRoot = FindRepositoryRoot();
            string path = Path.Combine(
                repositoryRoot,
                "src",
                "MqttZero",
                "Protocol",
                "MqttZeroPublishPropertyTransformer.cs");
            string text = File.ReadAllText(path);

            Assert.DoesNotContain("ArrayPool", text, StringComparison.Ordinal);
        }

        [Fact]
        public void NoMethodForwardsToSharedWireHelpers()
        {
            string repositoryRoot = FindRepositoryRoot();
            string[] sourceFiles = Directory
                .EnumerateFiles(
                    Path.Combine(repositoryRoot, "src"),
                    "*.cs",
                    SearchOption.AllDirectories)
                .Where(static path => !IsGeneratedPath(path))
                .ToArray();
            List<string> violations = [];
            foreach (string path in sourceFiles)
            {
                CompilationUnitSyntax root = CSharpSyntaxTree.ParseText(
                    File.ReadAllText(path),
                    path: path,
                    cancellationToken: TestContext.Current.CancellationToken)
                    .GetCompilationUnitRoot(TestContext.Current.CancellationToken);
                violations.AddRange(FindWireHelperForwards(path, root));
            }

            Assert.True(
                violations.Count == 0,
                "Call the shared wire helpers directly instead of wrapping them: " +
                Environment.NewLine +
                string.Join(Environment.NewLine, violations));
        }

        [Fact]
        public void WireHelperForwardRuleDetectsInlineForwards()
        {
            const string source = """
                internal static class Sample
                {
                    public static bool Forward(ref int reader, out int value)
                    {
                        return MqttZeroWireFormat.TryReadUInt16(ref reader, out value);
                    }
                }
                """;
            CompilationUnitSyntax root = CSharpSyntaxTree.ParseText(
                source,
                cancellationToken: TestContext.Current.CancellationToken)
                .GetCompilationUnitRoot(TestContext.Current.CancellationToken);

            List<string> violations = FindWireHelperForwards("inline.cs", root);

            Assert.Single(violations);
            Assert.Contains("Forward", violations[0], StringComparison.Ordinal);
        }

        [Fact]
        public void CancellationTokenParametersComeLast()
        {
            string repositoryRoot = FindRepositoryRoot();
            List<string> violations = [];
            string[] roots = ["src", "tests", "benchmarks", "samples"];
            foreach (string root in roots)
            {
                string directory = Path.Combine(repositoryRoot, root);
                if (!Directory.Exists(directory))
                {
                    continue;
                }

                foreach (string path in Directory.EnumerateFiles(
                    directory,
                    "*.cs",
                    SearchOption.AllDirectories))
                {
                    if (IsGeneratedPath(path))
                    {
                        continue;
                    }

                    CompilationUnitSyntax rootNode = CSharpSyntaxTree.ParseText(
                        File.ReadAllText(path),
                        path: path,
                        cancellationToken: TestContext.Current.CancellationToken)
                        .GetCompilationUnitRoot(
                            TestContext.Current.CancellationToken);
                    violations.AddRange(CreateCancellationTokenOrderViolations(
                        rootNode,
                        path));
                }
            }

            Assert.True(
                violations.Count == 0,
                "CancellationToken parameters must be last: " +
                Environment.NewLine +
                string.Join(Environment.NewLine, violations.Take(20)));
        }

        [Fact]
        public void CancellationTokenOrderRuleDetectsInlineViolation()
        {
            const string source = """
                internal sealed class Sample
                {
                    public void Run(
                        CancellationToken cancellationToken,
                        bool flag)
                    {
                    }
                }
                """;
            CompilationUnitSyntax root = CSharpSyntaxTree.ParseText(
                source,
                cancellationToken: TestContext.Current.CancellationToken)
                .GetCompilationUnitRoot(
                    TestContext.Current.CancellationToken);

            List<string> violations =
                CreateCancellationTokenOrderViolations(root, "inline.cs");

            Assert.Single(violations);
            Assert.Contains("Run", violations[0], StringComparison.Ordinal);
        }

        private static List<string> CreateCancellationTokenOrderViolations(
            CompilationUnitSyntax root,
            string path)
        {
            List<string> violations = [];
            foreach (BaseMethodDeclarationSyntax declaration in root
                .DescendantNodes()
                .OfType<BaseMethodDeclarationSyntax>())
            {
                string name = declaration switch
                {
                    MethodDeclarationSyntax method =>
                        method.Identifier.ValueText,
                    ConstructorDeclarationSyntax constructor =>
                        constructor.Identifier.ValueText,
                    OperatorDeclarationSyntax @operator =>
                        @operator.OperatorToken.Text,
                    ConversionOperatorDeclarationSyntax conversion =>
                        conversion.Type.ToString(),
                    DestructorDeclarationSyntax destructor =>
                        "~" + destructor.Identifier.ValueText,
                    _ => "member"
                };
                CheckCancellationTokenOrder(
                    path,
                    name,
                    declaration.ParameterList,
                    violations);
            }

            foreach (LocalFunctionStatementSyntax localFunction in root
                .DescendantNodes()
                .OfType<LocalFunctionStatementSyntax>())
            {
                CheckCancellationTokenOrder(
                    path,
                    localFunction.Identifier.ValueText,
                    localFunction.ParameterList,
                    violations);
            }

            return violations;
        }

        private static void CheckCancellationTokenOrder(
            string path,
            string name,
            ParameterListSyntax parameterList,
            List<string> violations)
        {
            bool seenCancellationToken = false;
            foreach (ParameterSyntax parameter in parameterList.Parameters)
            {
                bool isCancellationToken = IsCancellationTokenParameter(parameter);
                if (seenCancellationToken && !isCancellationToken)
                {
                    int line = parameter.GetLocation()
                        .GetLineSpan()
                        .StartLinePosition.Line + 1;
                    violations.Add(
                        $"{path}:{line}: method '{name}' has parameter " +
                        $"'{parameter.Identifier.ValueText}' after " +
                        "CancellationToken.");
                    break;
                }

                seenCancellationToken |= isCancellationToken;
            }
        }

        private static bool IsCancellationTokenParameter(
            ParameterSyntax parameter)
        {
            string type = parameter.Type?.ToString() ?? string.Empty;
            return type is
                "CancellationToken" or
                "System.Threading.CancellationToken" or
                "global::System.Threading.CancellationToken";
        }

        private static List<string> FindWireHelperForwards(
            string path,
            CompilationUnitSyntax root)
        {
            List<string> violations = [];
            foreach (MethodDeclarationSyntax method in root
                .DescendantNodes()
                .OfType<MethodDeclarationSyntax>())
            {
                if (method.Body == null || method.Body.Statements.Count != 1)
                {
                    continue;
                }

                if (method.Body.Statements[0] is not ReturnStatementSyntax
                    {
                        Expression: InvocationExpressionSyntax
                        {
                            Expression: MemberAccessExpressionSyntax memberAccess
                        }
                    })
                {
                    continue;
                }

                string target = memberAccess.Expression switch
                {
                    IdentifierNameSyntax identifier => identifier.Identifier.ValueText,
                    GenericNameSyntax generic => generic.Identifier.ValueText,
                    _ => string.Empty
                };
                if (target is "MqttZeroWireFormat" or "Mqtt5PropertyLayout")
                {
                    violations.Add(
                        $"{path}: method '{method.Identifier.ValueText}' only " +
                        $"forwards to {target}.");
                }
            }

            return violations;
        }

        private static void CheckLineEndings(string path, string text, List<string> violations)
        {
            for (int index = 0; index < text.Length; index++)
            {
                if (text[index] == '\r')
                {
                    if (index + 1 >= text.Length || text[index + 1] != '\n')
                    {
                        violations.Add($"{path}: contains a CR without LF.");
                        return;
                    }

                    index++;
                    continue;
                }

                if (text[index] == '\n')
                {
                    violations.Add($"{path}: contains an LF without CR.");
                    return;
                }
            }
        }

        private static void CheckBodies(
            string path,
            CompilationUnitSyntax root,
            List<string> violations)
        {
            foreach (MethodDeclarationSyntax method in root.DescendantNodes().OfType<MethodDeclarationSyntax>())
            {
                if (method.ExpressionBody != null)
                {
                    violations.Add($"{path}: method '{method.Identifier.ValueText}' uses an expression body.");
                }
            }

            foreach (IfStatementSyntax statement in root.DescendantNodes().OfType<IfStatementSyntax>())
            {
                if (statement.Statement is not BlockSyntax)
                {
                    violations.Add($"{path}: an if statement does not use braces.");
                }
            }

            foreach (ForStatementSyntax statement in root.DescendantNodes().OfType<ForStatementSyntax>())
            {
                if (statement.Statement is not BlockSyntax)
                {
                    violations.Add($"{path}: a for statement does not use braces.");
                }
            }

            foreach (ForEachStatementSyntax statement in root.DescendantNodes().OfType<ForEachStatementSyntax>())
            {
                if (statement.Statement is not BlockSyntax)
                {
                    violations.Add($"{path}: a foreach statement does not use braces.");
                }
            }

            foreach (WhileStatementSyntax statement in root.DescendantNodes().OfType<WhileStatementSyntax>())
            {
                if (statement.Statement is not BlockSyntax)
                {
                    violations.Add($"{path}: a while statement does not use braces.");
                }
            }
        }

        private static bool IsGeneratedPath(string path)
        {
            string normalized = path.Replace('\\', '/');
            return normalized.Contains("/obj/", StringComparison.Ordinal) ||
                normalized.Contains("/bin/", StringComparison.Ordinal) ||
                normalized.Contains("/artifacts/", StringComparison.Ordinal);
        }

        private static string FindRepositoryRoot()
        {
            DirectoryInfo? directory = new(AppContext.BaseDirectory);
            while (directory != null)
            {
                if (File.Exists(Path.Combine(directory.FullName, "MqttZero.slnx")))
                {
                    return directory.FullName;
                }

                directory = directory.Parent;
            }

            throw new InvalidOperationException("Could not locate the MqttZero repository root.");
        }
    }
}
