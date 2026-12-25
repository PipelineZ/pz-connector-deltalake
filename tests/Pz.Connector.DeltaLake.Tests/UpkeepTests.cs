using DeltaLake.Table;
using Microsoft.Extensions.Logging;
using Pz.Connectors.Abstractions;
using Xunit;

namespace Pz.Connector.DeltaLake.Tests;

public sealed class UpkeepTests : IDisposable
{
    private readonly string dir = Directory.CreateTempSubdirectory("pz-delta-upkeep").FullName;

    private string Log => Path.Combine(this.dir, "orders", "_delta_log");

    public void Dispose() => Directory.Delete(this.dir, recursive: true);

    private async Task WriteAsync(string mode, long from, long count, params (string Key, object? Value)[] options)
    {
        await using var sink = await ((ISinkConnector)new DeltaLakeConnector()).OpenAsync(
            new ConnectorConfig(new Dictionary<string, object?> { ["root"] = this.dir }), default);
        var spec = new OutputSpec("lake", "orders", mode, "fail_on_change", options.ToDictionary(o => o.Key, o => o.Value))
        {
            Keys = mode == "merge" ? ["id"] : [],
        };
        await using var session = await sink.BeginWriteAsync(spec, DeltaTestTable.Schema, default);
        await session.WriteBatchAsync(DeltaTestTable.Rows(from, count), default);
        await session.CommitAsync(default);
    }

    private int Compactions() =>
        Directory.GetFiles(this.Log, "*.json").Count(f => File.ReadAllText(f).Contains("\"OPTIMIZE\"", StringComparison.Ordinal));

    [Fact]
    public async Task A_write_without_the_options_does_no_upkeep()
    {
        for (var i = 0; i < 4; i++) { await this.WriteAsync("append", i * 10, 10); }

        Assert.Equal(0, this.Compactions());
        Assert.Empty(Directory.GetFiles(this.Log, "*.checkpoint.parquet"));
    }

    [Fact]
    public async Task Every_strategy_keeps_its_rows_through_compaction_and_checkpoints()
    {
        (string, object?)[] upkeep = [("compact_every", 3), ("checkpoint_every", 2)];
        for (var i = 0; i < 6; i++) { await this.WriteAsync("append", i * 10, 10, upkeep); }
        await this.WriteAsync("merge", 55, 10, upkeep);

        Assert.InRange(this.Compactions(), 1, 3);
        Assert.NotEmpty(Directory.GetFiles(this.Log, "*.checkpoint.parquet"));
        var rows = await DeltaReader.RowsAsync(Path.Combine(this.dir, "orders"));
        Assert.Equal(Enumerable.Range(0, 65).Select(i => (long)i), rows.Select(r => r.Id));

        await this.WriteAsync("replace", 100, 3, upkeep);
        Assert.Equal(3, await DeltaReader.CountAsync(Path.Combine(this.dir, "orders")));
    }

    /// <summary>What a checkpoint costs, pinned because the docs promise it: log entries inside the
    /// retention stay, and those past it go with the next commit.</summary>
    [Theory]
    [InlineData(1, 7)] // the create, four appends, then two more
    [InlineData(90, 2)] // the checkpointed version and the one after it
    public async Task After_a_checkpoint_only_entries_past_the_log_retention_go(int daysOld, int left)
    {
        for (var i = 0; i < 4; i++) { await this.WriteAsync("append", i, 1); }
        foreach (var file in Directory.GetFiles(this.Log))
        {
            File.SetLastWriteTimeUtc(file, DateTime.UtcNow.AddDays(-daysOld));
        }

        await this.WriteAsync("append", 4, 1, ("checkpoint_every", 5));
        await this.WriteAsync("append", 5, 1);

        Assert.Equal(left, Directory.GetFiles(this.Log, "*.json").Length);
        Assert.Equal(6, await DeltaReader.CountAsync(Path.Combine(this.dir, "orders")));
    }

    [Theory]
    [InlineData(0, 1, 1, true)]
    [InlineData(9, 10, 10, true)]
    [InlineData(10, 11, 10, false)]
    [InlineData(8, 13, 10, true)] // one append, several commits
    [InlineData(10, 10, 10, false)] // nothing was written
    public void A_multiple_is_crossed_not_landed_on(ulong before, ulong after, long every, bool crossed) =>
        Assert.Equal(crossed, DeltaUpkeep.Crosses(before, after, every));

    [Fact]
    public void No_option_crosses_nothing() => Assert.False(DeltaUpkeep.Crosses(0, 100, null));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failure_after_the_commit_is_a_warning_and_the_checkpoint_still_runs(bool cancelled)
    {
        var log = new ListLogger();
        var checkpoints = 0;
        using var table = new FakeDeltaTable
        {
            OnVersion = () => 1,
            OnOptimizeAsync = _ => throw (cancelled ? new OperationCanceledException() : new InvalidOperationException("lost the race")),
            OnCheckpointAsync = _ => { checkpoints++; return Task.CompletedTask; },
        };

        await new DeltaUpkeep(0, new DeltaWriteOptions("append", [], [], null, 1, 1, 1), "orders", log).RunAsync(table, default);

        Assert.Equal(1, checkpoints);
        Assert.Contains("the write is committed", Assert.Single(log.Warnings));
    }

    [Theory]
    [InlineData("compact_every")]
    [InlineData("checkpoint_every")]
    public async Task Zero_is_refused_before_a_table_is_created(string option)
    {
        var ex = await Assert.ThrowsAsync<PzConnectorException>(() => this.WriteAsync("append", 0, 1, (option, 0)));
        Assert.Contains(option, ex.Message);
        Assert.False(Directory.Exists(this.Log));
    }

    private sealed class ListLogger : ILogger
    {
        public List<string> Warnings { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? ex, Func<TState, Exception?, string> format)
        {
            if (level == LogLevel.Warning) { this.Warnings.Add(format(state, ex)); }
        }
    }
}
