using DeltaLake.Interfaces;
using DeltaLake.Table;
using Microsoft.Extensions.Logging;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.DeltaLake;

/// <summary>What a write does for the table after its own commit: <c>compact_every</c> rewrites small
/// files into larger ones, <c>checkpoint_every</c> writes the log's state to one file so a reader does not
/// replay every commit. Both count table versions, and run when a write crosses a multiple.
///
/// Neither deletes a data file. A compaction is one more commit; the files it replaced stay on disk, where
/// older versions still read them. Vacuum is what removes them, and it is not offered. A checkpoint does
/// have a cost of that kind, though: once one exists, delta-rs's next commit removes the log entries before it
/// that are past the table's log retention (30 days unless the table says otherwise), so those versions can
/// no longer be read. That is why it is opt-in and not a default.
///
/// A failure here is a warning, never an exception. The rows are committed by now, so failing the write
/// would make the engine retry it, and a retried append writes them twice. Losing a race against another
/// writer is the ordinary failure, and the next multiple tries again.</summary>
internal sealed class DeltaUpkeep(ulong versionAtOpen, DeltaWriteOptions options, string output, ILogger logger)
{
    /// <summary>Null when the write asks for no upkeep.</summary>
    public static async Task<DeltaUpkeep?> StartAsync(ITable table, DeltaWriteOptions options, string output, ILogger logger) =>
        options.CompactEvery is null && options.CheckpointEvery is null
            ? null
            : new DeltaUpkeep(await VersionAsync(table).ConfigureAwait(false), options, output, logger);

    public async Task RunAsync(ITable table, CancellationToken ct)
    {
        var stats = ConnectorStats.Current;
        try
        {
            var committed = await VersionAsync(table).ConfigureAwait(false);

            // Compaction first, so that the checkpoint already describes the compacted table.
            if (Crosses(versionAtOpen, committed, options.CompactEvery))
            {
                await this.TryAsync("compaction", stats, () => table.OptimizeAsync(new OptimizeOptions(), ct)).ConfigureAwait(false);
                if (await VersionAsync(table).ConfigureAwait(false) > committed)
                {
                    stats.AddExtra(DeltaTelemetry.CommitsExtra, 1);
                }
            }

            if (Crosses(versionAtOpen, committed, options.CheckpointEvery))
            {
                await this.TryAsync("checkpoint", stats, () => table.CheckpointAsync(ct)).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            this.Warn("upkeep", ex);
        }
    }

    /// <summary>Whether (<paramref name="before"/>, <paramref name="after"/>] holds a multiple of
    /// <paramref name="every"/>. One append can commit several versions, so landing exactly on a multiple is
    /// not the test.</summary>
    internal static bool Crosses(ulong before, ulong after, long? every) =>
        every is { } n && after > before && after / (ulong)n > before / (ulong)n;

    private async Task TryAsync(string what, IConnectorStats stats, Func<Task> work)
    {
        try
        {
            stats.AddRequests(1);
            await DeltaBigStack.RunAsync(work).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            this.Warn(what, ex);
        }
    }

    /// <summary>Translated first: that is where credentials are taken out of a delta-rs message. Not for a
    /// cancellation, which the translation throws again: the write must still report its commit.</summary>
    private void Warn(string what, Exception ex) => logger.LogWarning(
        "deltalake: output {Output}: the write is committed, but the {What} after it failed: {Reason}", output, what,
        ex is OperationCanceledException
            ? "the run was cancelled"
            : DeltaErrors.Translate(ex, DeltaOperationKind.Write, $"{what} of output '{output}'", options.Keys).Message);

    private static Task<ulong> VersionAsync(ITable table) =>
        DeltaBigStack.RunAsync(() => Task.FromResult(table.Version() ?? 0));
}
