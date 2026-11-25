namespace EdgeAgent.Tests;

/// <summary>Finds the repository from the test binaries, for tests that read git-ignored local data.</summary>
internal static class RepoPaths
{
    public static string Root()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "StoreBridge.slnx"))) dir = dir.Parent;
        return dir?.FullName ?? throw new InvalidOperationException("StoreBridge.slnx not found above the test binaries");
    }
}
