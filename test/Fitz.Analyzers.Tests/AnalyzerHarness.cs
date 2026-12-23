using System.Collections.Immutable;
using Cntryl.Fitz.CodeFixes;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace Cntryl.Fitz.Analyzers.Tests;

/// <summary>
/// Compiles source as an ordinary consumer, then runs the Fitz analyzer and its code fixes on it.
/// Source that does not compile fails the test, both before and after a fix.
/// </summary>
static class AnalyzerHarness
{
    static readonly ImmutableArray<MetadataReference> References = [.. GetReferences()];

    internal static async Task<Compilation> GetCompilationAsync(string source)
    {
        using var workspace = CreateWorkspace(source, OutputKind.DynamicallyLinkedLibrary, out var document);
        return await CompileAsync(document);
    }

    internal static async Task<ImmutableArray<Diagnostic>> GetDiagnosticsAsync(string source)
    {
        using var workspace = CreateWorkspace(source, OutputKind.DynamicallyLinkedLibrary, out var document);
        return await AnalyzeAsync(document);
    }

    /// <summary>The titles of every fix offered for the discarded handles in <paramref name="source"/>.</summary>
    internal static async Task<List<string>> GetRetainFixTitlesAsync(string source)
    {
        using var workspace = CreateWorkspace(source, OutputKind.DynamicallyLinkedLibrary, out var document);
        var diagnostics = await GetDiscardedHandlesAsync(document);
        Assert.NotEmpty(diagnostics);
        var titles = new List<string>();

        foreach (var diagnostic in diagnostics)
        {
            titles.AddRange((await GetFixesAsync(document, diagnostic)).Select(static action => action.Title));
        }

        return titles;
    }

    /// <summary>Applies the only fix for the only discarded handle in <paramref name="source"/>.</summary>
    internal static async Task<string> ApplyRetainFixAsync(string source)
    {
        using var workspace = CreateWorkspace(source, OutputKind.DynamicallyLinkedLibrary, out var document);
        var diagnostic = Assert.Single(await GetDiscardedHandlesAsync(document));
        var action = Assert.Single(await GetFixesAsync(document, diagnostic));
        return await ApplyAsync(workspace, document, action);
    }

    /// <summary>Applies Fix All to every discarded handle in <paramref name="source"/>.</summary>
    internal static async Task<string> ApplyRetainFixAllAsync(
        string source,
        OutputKind outputKind = OutputKind.DynamicallyLinkedLibrary
    )
    {
        using var workspace = CreateWorkspace(source, outputKind, out var document);
        _ = await CompileAsync(document);
        var provider = new FitzCodeFixProvider();
        var action = await provider.GetFixAllProvider().GetFixAsync(new FixAllContext(
            document,
            provider,
            FixAllScope.Document,
            "FitzRetainHandle",
            [FitzDiagnostics.DiscardedHandleId],
            new AnalyzerDiagnosticProvider(),
            CancellationToken.None));
        Assert.NotNull(action);
        return await ApplyAsync(workspace, document, action);
    }

    static AdhocWorkspace CreateWorkspace(string source, OutputKind outputKind, out Document document)
    {
        var workspace = new AdhocWorkspace();
        var project = workspace.AddProject("Consumer", LanguageNames.CSharp)
            .WithCompilationOptions(new CSharpCompilationOptions(outputKind))
            .WithParseOptions(new CSharpParseOptions(LanguageVersion.Preview))
            .AddMetadataReferences(References);
        Assert.True(workspace.TryApplyChanges(project.Solution));
        document = workspace.AddDocument(project.Id, "Consumer.cs", SourceText.From(
            "global using System;\nglobal using System.Threading;\nglobal using System.Threading.Tasks;\nglobal using Cntryl.Fitz;\n" + source));
        return workspace;
    }

    static async Task<Compilation> CompileAsync(Document document)
    {
        var compilation = await document.Project.GetCompilationAsync();
        Assert.NotNull(compilation);
        Assert.DoesNotContain(compilation.GetDiagnostics(), static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error);
        return compilation;
    }

    static async Task<ImmutableArray<Diagnostic>> AnalyzeAsync(Document document)
    {
        var compilation = await CompileAsync(document);
        return await compilation.WithAnalyzers([new FitzUsageAnalyzer()]).GetAnalyzerDiagnosticsAsync();
    }

    static async Task<List<Diagnostic>> GetDiscardedHandlesAsync(Document document) =>
        [.. (await AnalyzeAsync(document)).Where(static diagnostic => diagnostic.Id == FitzDiagnostics.DiscardedHandleId)];

    static async Task<List<CodeAction>> GetFixesAsync(Document document, Diagnostic diagnostic)
    {
        var actions = new List<CodeAction>();
        await new FitzCodeFixProvider().RegisterCodeFixesAsync(new CodeFixContext(
            document,
            diagnostic,
            (action, _) => actions.Add(action),
            CancellationToken.None));
        return actions;
    }

    static async Task<string> ApplyAsync(AdhocWorkspace workspace, Document document, CodeAction action)
    {
        foreach (var operation in await action.GetOperationsAsync(CancellationToken.None))
        {
            operation.Apply(workspace, CancellationToken.None);
        }

        var changed = workspace.CurrentSolution.GetDocument(document.Id);
        Assert.NotNull(changed);
        _ = await CompileAsync(changed);
        return (await changed.GetTextAsync()).ToString();
    }

    static IEnumerable<MetadataReference> GetReferences()
    {
        var trustedAssemblies = (string?)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES");
        Assert.NotNull(trustedAssemblies);

        foreach (var path in trustedAssemblies.Split(Path.PathSeparator))
        {
            yield return MetadataReference.CreateFromFile(path);
        }

        yield return MetadataReference.CreateFromFile(typeof(ILeaseClient).Assembly.Location);
        yield return MetadataReference.CreateFromFile(typeof(FitzClient).Assembly.Location);
    }

    sealed class AnalyzerDiagnosticProvider : FixAllContext.DiagnosticProvider
    {
        public override Task<IEnumerable<Diagnostic>> GetAllDiagnosticsAsync(Project project, CancellationToken ct) =>
            GetProjectDiagnosticsAsync(project, ct);

        public override async Task<IEnumerable<Diagnostic>> GetProjectDiagnosticsAsync(Project project, CancellationToken ct)
        {
            var compilation = await project.GetCompilationAsync(ct);
            Assert.NotNull(compilation);
            return await compilation.WithAnalyzers([new FitzUsageAnalyzer()]).GetAnalyzerDiagnosticsAsync(ct);
        }

        public override async Task<IEnumerable<Diagnostic>> GetDocumentDiagnosticsAsync(Document document, CancellationToken ct)
        {
            var tree = await document.GetSyntaxTreeAsync(ct);
            var all = await GetProjectDiagnosticsAsync(document.Project, ct);
            return all.Where(diagnostic => diagnostic.Location.SourceTree == tree);
        }
    }
}
