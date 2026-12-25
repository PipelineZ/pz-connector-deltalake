using Pz.Connectors.Abstractions;
using Xunit;

namespace Pz.Connector.DeltaLake.Tests;

/// <summary>The Azure backend, against a real Azurite. Same two-translation problem the MinIO suite
/// exists for, with a different shape on each side: DuckDB takes the connection string whole, while
/// delta-rs has no connection-string key at all and gets the string decomposed into the account, key
/// and endpoint options it does recognize.
///
/// Coverage here is narrower than the S3 suite's, and docs/compatibility.md states the gaps rather than
/// implying they are covered:
/// <list type="bullet">
/// <item><description>Concurrent commits are not exercised.</description></item>
/// <item><description>ADLS Gen2 (<c>abfss://</c>) is covered by nothing at all. Azurite emulates the
/// Blob endpoint only.</description></item>
/// </list></summary>
[Collection("azurite")]
public class AzuriteTests(AzuriteLake lake)
{
    /// <summary>Write through delta-rs, read back through DuckDB's <c>delta_scan</c> — the two
    /// credential translations proven to describe the same account, container and
    /// endpoint.</summary>
    [SkippableFact]
    public async Task A_table_written_to_azure_is_readable_by_duckdb_delta_scan()
    {
        DockerFacts.SkipUnlessDocker();
        DockerFacts.SkipIfOffline();
        lake.SkipIfUnavailable();
        Skip.IfNot(await TestNetwork.CanInstallDuckDbExtensionsAsync(),
            "the duckdb delta extension could not be installed");
        Skip.IfNot(lake.WellKnownBlobPort,
            "azurite is not on port 10000, which the duckdb delta extension's kernel resolves for an " +
            "emulator connection string regardless of the endpoint it was given");

        const string Entity = "az_roundtrip";
        var config = lake.Config();
        var written = await ObjectStoreLake.WriteAsync(config, Spec(Entity, "append"),
            DeltaTestTable.Rows(0, 120), DeltaTestTable.Rows(120, 80));

        Assert.Equal(200, written.RowsWritten);
        Assert.Equal(Enumerable.Range(0, 200).Select(i => (long)i), await ObjectStoreLake.ScanIdsAsync(config, Entity));
    }

    /// <summary>The same write read back through delta-rs, which needs nothing off the network and
    /// nothing off a well-known port — so what an azure write actually COMMITS is asserted on every
    /// machine with docker, not only on one where port 10000 was free.</summary>
    [SkippableFact]
    public async Task An_azure_write_commits_the_rows_it_reports()
    {
        DockerFacts.SkipUnlessDocker();
        DockerFacts.SkipIfOffline();
        lake.SkipIfUnavailable();

        const string Entity = "az_commit";
        var config = lake.Config();
        var written = await ObjectStoreLake.WriteAsync(config, Spec(Entity, "append"), DeltaTestTable.Rows(0, 40));

        Assert.Equal(40, written.RowsWritten);
        var rows = await ObjectStoreLake.RowsAsync(AzuriteLake.Location(Entity), config);
        Assert.Equal(Enumerable.Range(0, 40).Select(i => (long)i), rows.Select(r => r.Id));
    }

    /// <summary>Every strategy against one table that already has commits: each write has to read the
    /// log the previous one left and commit the next version. Azurite up to 3.35.0 refused the second
    /// commit through a generic endpoint; 3.38.0 takes it.</summary>
    [SkippableFact]
    public async Task Append_merge_and_replace_commit_in_turn_to_one_azure_table()
    {
        DockerFacts.SkipUnlessDocker();
        DockerFacts.SkipIfOffline();
        lake.SkipIfUnavailable();

        const string Entity = "az_strategies";
        var config = lake.Config();
        await ObjectStoreLake.WriteAsync(config, Spec(Entity, "append"), DeltaTestTable.Rows(0, 5));
        await ObjectStoreLake.WriteAsync(config, Spec(Entity, "append"), DeltaTestTable.Rows(5, 5));
        Assert.Equal(Ids(0, 10), await IdsAsync(config, Entity));

        // Ids 8 and 9 match, 10 to 12 are new.
        await ObjectStoreLake.WriteAsync(config, Spec(Entity, "merge") with { Keys = ["id"] }, DeltaTestTable.Rows(8, 5));
        Assert.Equal(Ids(0, 13), await IdsAsync(config, Entity));

        await ObjectStoreLake.WriteAsync(config, Spec(Entity, "replace"), DeltaTestTable.Rows(100, 3));
        Assert.Equal(Ids(100, 3), await IdsAsync(config, Entity));
    }

    private static IEnumerable<long> Ids(int start, int count) => Enumerable.Range(start, count).Select(i => (long)i);

    private static async Task<IEnumerable<long>> IdsAsync(ConnectorConfig config, string entity) =>
        (await ObjectStoreLake.RowsAsync(AzuriteLake.Location(entity), config)).Select(r => r.Id).Order();

    /// <summary>An http BlobEndpoint is what an emulator and an on-prem gateway both look like, and
    /// object_store's Azure client refuses one unless allow_http is set — with a message
    /// ("HTTP error: builder error") that names neither http nor the endpoint. There is no
    /// <c>use_ssl</c> on an azure root to hang the decision on (validation refuses it, PZDL0102), so
    /// the scheme the user already wrote into the connection string is what decides. This fact is the
    /// teeth: every other azure fact in this file fails outright without that option.</summary>
    [Fact]
    public void An_http_blob_endpoint_opts_into_plain_http_and_an_https_one_does_not()
    {
        var http = DeltaStorageOptions.Build(new ConnectorConfig(new Dictionary<string, object?>
        {
            ["root"] = "az://c/delta",
            ["connection_string"] =
                "DefaultEndpointsProtocol=http;AccountName=a;AccountKey=k;BlobEndpoint=http://127.0.0.1:10000/a",
        }));
        Assert.Equal("true", http["AZURE_ALLOW_HTTP"]);

        var https = DeltaStorageOptions.Build(new ConnectorConfig(new Dictionary<string, object?>
        {
            ["root"] = "az://c/delta",
            ["connection_string"] =
                "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=k;BlobEndpoint=https://a.blob.core.windows.net",
        }));
        Assert.False(https.ContainsKey("AZURE_ALLOW_HTTP"));

        // No endpoint at all is the ordinary Azure deployment: object_store resolves the account's own
        // https URL, and nothing here should be loosening that.
        var plain = DeltaStorageOptions.Build(new ConnectorConfig(new Dictionary<string, object?>
        {
            ["root"] = "az://c/delta", ["account_name"] = "a", ["account_key"] = "k",
        }));
        Assert.False(plain.ContainsKey("AZURE_ALLOW_HTTP"));
    }

    /// <summary>The azure half of the secret-hygiene tripwire, with teeth of its own rather than
    /// borrowed from a sibling fact. Asserting only "some PZDL error without the key in it" is not
    /// enough: that also holds when the write never leaves the process — measured, the
    /// AZURE_ALLOW_HTTP mutation makes every azure write fail at the transport builder, and this fact
    /// passed under it. So it additionally asserts the failure is a 403 from the SERVICE, which is
    /// what proves the wrong key was actually presented and rejected rather than never sent.</summary>
    [SkippableFact]
    public async Task A_rejected_credential_is_reported_without_the_account_key_in_the_message()
    {
        DockerFacts.SkipUnlessDocker();
        DockerFacts.SkipIfOffline();
        lake.SkipIfUnavailable();

        const string WrongKey = "cHpkbC1ub3QtdGhlLXJlYWwtYWNjb3VudC1rZXk=";
        var wrong = System.Text.RegularExpressions.Regex.Replace(
            lake.ConnectionString, @"AccountKey=[^;]+", $"AccountKey={WrongKey}");

        var ex = await Assert.ThrowsAsync<PzConnectorException>(() =>
            ObjectStoreLake.WriteAsync(lake.Config(wrong), Spec("az_badcred", "append"), DeltaTestTable.Rows(0, 5)));

        for (Exception? e = ex; e is not null; e = e.InnerException)
        {
            Assert.DoesNotContain(WrongKey, e.Message, StringComparison.Ordinal);
        }

        Assert.StartsWith("PZDL", ex.Message, StringComparison.Ordinal);

        // Reached Azurite and was refused there. "builder error" is what a request that never left the
        // process reports, and it is the outcome this assertion exists to tell apart from a genuine
        // authentication rejection.
        Assert.Contains("403", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("builder error", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    private static OutputSpec Spec(string entity, string mode) =>
        new("lake", entity, mode, "fail_on_change", new Dictionary<string, object?>());
}
