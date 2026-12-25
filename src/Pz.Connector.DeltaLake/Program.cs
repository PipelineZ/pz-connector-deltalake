using Pz.Connector.DeltaLake;
using Pz.Connectors.Sdk;

return await PzConnectorHost.RunAsync(args, ctx => new DeltaLakeConnector(ctx.LoggerFactory)).ConfigureAwait(false);
