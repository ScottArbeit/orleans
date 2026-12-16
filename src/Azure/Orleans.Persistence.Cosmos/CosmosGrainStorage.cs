using System.Net;
using System.Threading;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Storage;
using Orleans.Serialization.Serializers;

namespace Orleans.Persistence.Cosmos;

/// <summary>
/// Stores Orleans grain state in Azure Cosmos DB.
/// </summary>
public sealed partial class CosmosGrainStorage : IGrainStorage, ILifecycleParticipant<ISiloLifecycle>
{
    private const string ANY_ETAG = "*";
    private const string GRAINTYPE_PARTITION_KEY_PATH = "/GrainType";
    private static readonly string[] HIERARCHICAL_PARTITION_KEY_PATHS = [
        CosmosGrainStorageOptions.DEFAULT_PARTITION_KEY_PATH,
        "/PartitionKey2",
        "/PartitionKey3"
    ];
    private readonly ILogger _logger;
    private readonly CosmosGrainStorageOptions _options;
    private readonly string _name;
    private readonly IServiceProvider _serviceProvider;
    private readonly string _serviceId;
    private readonly string[] _partitionKeyPaths;
    private readonly IDocumentIdProvider _documentIdProvider;
    private readonly IActivatorProvider _activatorProvider;
    private readonly ICosmosOperationExecutor _executor;
    private CosmosClient _client = default!;
    private Container _container = default!;

    /// <summary>
    /// Initializes a new instance of the <see cref="CosmosGrainStorage"/> class.
    /// </summary>
    /// <param name="name">The storage provider name.</param>
    /// <param name="options">The storage provider options.</param>
    /// <param name="loggerFactory">The logger factory.</param>
    /// <param name="serviceProvider">The service provider.</param>
    /// <param name="clusterOptions">The cluster options.</param>
    /// <param name="documentIdProvider">The provider used to create Cosmos DB document identifiers.</param>
    /// <param name="activatorProvider">The provider used to create grain state instances.</param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="options"/> or <paramref name="clusterOptions"/> is <see langword="null"/>.
    /// </exception>
    public CosmosGrainStorage(
        string name,
        CosmosGrainStorageOptions options,
        ILoggerFactory loggerFactory,
        IServiceProvider serviceProvider,
        IOptions<ClusterOptions> clusterOptions,
        IDocumentIdProvider documentIdProvider,
        IActivatorProvider activatorProvider)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(clusterOptions);

        _logger = loggerFactory.CreateLogger<CosmosGrainStorage>();
        _options = options;
        _name = name;
        _serviceProvider = serviceProvider;
        _serviceId = clusterOptions.Value.ServiceId;
        _documentIdProvider = documentIdProvider;
        _activatorProvider = activatorProvider;
        _executor = options.OperationExecutor;
        _partitionKeyPaths = GetPartitionKeyPaths(options, name);
    }

    /// <inheritdoc/>
    public Task ReadStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState)
        => ReadStateAsync(grainType, grainId, grainState, CancellationToken.None);

    /// <inheritdoc/>
    public async Task ReadStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(grainState);
        cancellationToken.ThrowIfCancellationRequested();

        var documentKey = await ResolveDocumentKey(grainType, grainId);
        var id = documentKey.DocumentId;
        cancellationToken.ThrowIfCancellationRequested();

        LogTraceReadingState(grainType, id, grainId, _options.ContainerName, FormatPartitionKey(documentKey));

        try
        {
            var entity = await _executor.ExecuteOperation(static args =>
            {
                var (self, id, pk, cancellationToken) = args;
                return self._container.ReadItemAsync<GrainStateEntity<T>>(id, pk, cancellationToken: cancellationToken);
            },
            (this, id, documentKey.PartitionKey, cancellationToken), cancellationToken).ConfigureAwait(false);


            if (entity.Resource.State != null)
            {
                grainState.State = entity.Resource.State;
                grainState.RecordExists = true;
            }
            else
            {
                grainState.State = CreateInstance<T>();
                grainState.RecordExists = false;
            }

            grainState.ETag = entity.Resource.ETag;
        }
        catch (CosmosException dce)
        {
            if (dce.StatusCode == HttpStatusCode.NotFound)
            {
                // State is new, just activate a default and return.
                ResetGrainState(grainState);
                return;
            }

            LogErrorReadingState(dce, grainType, id);
            WrappedException.CreateAndRethrow(dce);
            throw;
        }
        catch (Exception exc) when (exc is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            LogErrorReadingState(exc, grainType, id);
            WrappedException.CreateAndRethrow(exc);
            throw;
        }
    }

    /// <inheritdoc/>
    public Task WriteStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState)
        => WriteStateAsync(grainType, grainId, grainState, CancellationToken.None);

    /// <inheritdoc/>
    public async Task WriteStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(grainState);
        cancellationToken.ThrowIfCancellationRequested();

        var documentKey = await ResolveDocumentKey(grainType, grainId);
        var id = documentKey.DocumentId;
        cancellationToken.ThrowIfCancellationRequested();

        LogTraceWritingState(grainType, id, grainId, grainState.ETag, _options.ContainerName, FormatPartitionKey(documentKey));

        ItemResponse<GrainStateEntity<T>>? response = null;

        try
        {
            var entity = CreateEntity(documentKey, grainType, grainState.State, grainState.ETag);

            var pk = documentKey.PartitionKey;
            if (string.IsNullOrWhiteSpace(grainState.ETag))
            {
                response = await _executor.ExecuteOperation(
                    static args =>
                    {
                        var (self, entity, pk, cancellationToken) = args;
                        return self._container.CreateItemAsync(entity, pk, cancellationToken: cancellationToken);
                    },
                    (this, entity, pk, cancellationToken), cancellationToken).ConfigureAwait(false);
            }
            else if (grainState.ETag == ANY_ETAG)
            {
                var requestOptions = new ItemRequestOptions { IfMatchEtag = grainState.ETag };
                response = await _executor.ExecuteOperation(
                    static args =>
                    {
                        var (self, entity, pk, requestOptions, cancellationToken) = args;
                        return self._container.UpsertItemAsync(entity, pk, requestOptions, cancellationToken);
                    },
                    (this, entity, pk, requestOptions, cancellationToken), cancellationToken).ConfigureAwait(false);
            }
            else
            {
                var requestOptions = new ItemRequestOptions { IfMatchEtag = grainState.ETag };
                response = await _executor.ExecuteOperation(
                    static args =>
                    {
                        var (self, entity, pk, requestOptions, cancellationToken) = args;
                        return self._container.ReplaceItemAsync(entity, entity.Id, pk, requestOptions, cancellationToken);
                    },
                    (this, entity, pk, requestOptions, cancellationToken), cancellationToken).ConfigureAwait(false);
            }

            grainState.ETag = response.Resource.ETag;
            grainState.RecordExists = true;
        }
        catch (CosmosException ex) when (ex.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict or HttpStatusCode.NotFound)
        {
            throw new CosmosConditionNotSatisfiedException(grainType, grainId, _options.ContainerName, "Unknown", grainState.ETag);
        }
        catch (Exception exc) when (exc is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            LogErrorWritingState(exc, grainType, id);
            WrappedException.CreateAndRethrow(exc);
            throw;
        }
    }

    /// <inheritdoc/>
    public Task ClearStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState)
        => ClearStateAsync(grainType, grainId, grainState, CancellationToken.None);

    /// <inheritdoc/>
    public async Task ClearStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(grainState);
        cancellationToken.ThrowIfCancellationRequested();

        var documentKey = await ResolveDocumentKey(grainType, grainId);
        var id = documentKey.DocumentId;
        cancellationToken.ThrowIfCancellationRequested();

        LogTraceClearingState(grainType, id, grainId, grainState.ETag, _options.DeleteStateOnClear, _options.ContainerName, FormatPartitionKey(documentKey));

        var pk = documentKey.PartitionKey;
        var requestOptions = new ItemRequestOptions { IfMatchEtag = grainState.ETag };
        try
        {
            if (_options.DeleteStateOnClear)
            {
                if (string.IsNullOrWhiteSpace(grainState.ETag))
                {
                    try
                    {
                        var entity = await _executor.ExecuteOperation(static args =>
                        {
                            var (self, id, pk, cancellationToken) = args;
                            return self._container.ReadItemAsync<GrainStateEntity<T>>(id, pk, cancellationToken: cancellationToken);
                        },
                        (this, id, pk, cancellationToken), cancellationToken).ConfigureAwait(false);

                        // State exists but the current activation has not observed state creation. Therefore, we have inconsistent
                        // state and should throw to give the grain a chance to deactivate and recover.
                        throw new CosmosConditionNotSatisfiedException(grainType, grainId, _options.ContainerName, "None", entity.ETag);
                    }
                    catch (CosmosException dce) when (dce.StatusCode == HttpStatusCode.NotFound)
                    {
                        // Ignore, since this is the expected outcome.
                        // All other exceptions will be handled by the outer catch blocks.
                    }
                }
                else
                {
                    await _executor.ExecuteOperation(static args =>
                    {
                        var (self, id, pk, requestOptions, cancellationToken) = args;
                        return self._container.DeleteItemAsync<GrainStateEntity<T>>(id, pk, requestOptions, cancellationToken);
                    },
                    (this, id, pk, requestOptions, cancellationToken), cancellationToken);
                }

                ResetGrainState(grainState);
            }
            else
            {
                var entity = CreateEntity<T>(documentKey, grainType, default, grainState.ETag);

                var response = await _executor.ExecuteOperation(static args =>
                {
                    var (self, grainState, entity, pk, requestOptions, cancellationToken) = args;
                    return grainState.ETag switch
                    {
                        null or { Length: 0 } => self._container.CreateItemAsync(entity, pk, cancellationToken: cancellationToken),
                        ANY_ETAG => self._container.ReplaceItemAsync(entity, entity.Id, pk, requestOptions, cancellationToken),
                        _ => self._container.ReplaceItemAsync(entity, entity.Id, pk, requestOptions, cancellationToken),
                    };
                },
                (this, grainState, entity, pk, requestOptions, cancellationToken), cancellationToken).ConfigureAwait(false);

                grainState.ETag = response.Resource.ETag;
                grainState.RecordExists = false;
                grainState.State = CreateInstance<T>();
            }
        }
        catch (CosmosException ex) when (ex.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict or HttpStatusCode.NotFound)
        {
            throw new CosmosConditionNotSatisfiedException(grainType, grainId, _options.ContainerName, "Unknown", grainState.ETag ?? "Unknown");
        }
        catch (Exception exc) when (exc is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            LogErrorClearingState(exc, grainType, id);
            WrappedException.CreateAndRethrow(exc);
            throw;
        }
    }

    /// <inheritdoc/>
    public void Participate(ISiloLifecycle lifecycle)
    {
        lifecycle.Subscribe(OptionFormattingUtilities.Name<CosmosGrainStorage>(_name), _options.InitStage, Init);
    }

    private async Task Init(CancellationToken ct)
    {
        var stopWatch = Stopwatch.StartNew();

        try
        {
            LogDebugInit(_name, _serviceId, _options.ContainerName, _options.DeleteStateOnClear);

            if (IsHierarchical && _documentIdProvider is DefaultDocumentIdProvider)
            {
                throw new OrleansConfigurationException(
                    $"Azure Cosmos DB grain storage provider '{_name}' is configured for {_partitionKeyPaths.Length}-level hierarchical partition keys, but the default or legacy document identifier provider supplies only one partition-key value. Configure an HPK-aware {nameof(IDocumentIdProvider)}.");
            }

            await InitializeCosmosClient().ConfigureAwait(false);
            _container = _client.GetContainer(_options.DatabaseName, _options.ContainerName);

            if (IsHierarchical)
            {
                await InitializeHierarchicalContainer(ct).ConfigureAwait(false);
            }
            else if (_options.IsResourceCreationEnabled)
            {
                // Single-level partitioning keeps the startup contract that predates hierarchical partition keys:
                // the container is only touched when resource creation is enabled, and its partition-key path is
                // not validated against the configured one. Existing deployments must start exactly as before.
                if (_options.CleanResourcesOnInitialization)
                {
                    await TryDeleteDatabase().ConfigureAwait(false);
                }

                await TryCreateResources().ConfigureAwait(false);
            }

            stopWatch.Stop();
            LogDebugInitializingProvider(_name, GetType().Name, _options.InitStage, stopWatch.ElapsedMilliseconds);
        }
        catch (Exception ex)
        {
            stopWatch.Stop();
            LogErrorInitializationFailed(ex, _name, GetType().Name, _options.InitStage, stopWatch.ElapsedMilliseconds);
            WrappedException.CreateAndRethrow(ex);
            throw;
        }
    }

    private async Task InitializeCosmosClient()
    {
        try
        {
            _client = await _options.CreateClient(_serviceProvider).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            LogErrorInitializingClient(ex);
            WrappedException.CreateAndRethrow(ex);
            throw;
        }
    }

    private async Task TryCreateResources()
    {
        var dbResponse = await _client.CreateDatabaseIfNotExistsAsync(_options.DatabaseName, _options.DatabaseThroughput);
        var db = dbResponse.Database;

        var stateContainer = _partitionKeyPaths.Length == 1
            ? new ContainerProperties(_options.ContainerName, _partitionKeyPaths[0])
            : new ContainerProperties(_options.ContainerName, _partitionKeyPaths);
        stateContainer.IndexingPolicy.IndexingMode = IndexingMode.Consistent;
        stateContainer.IndexingPolicy.ExcludedPaths.Add(new ExcludedPath { Path = "/*" });
        stateContainer.IndexingPolicy.IncludedPaths.Add(new IncludedPath { Path = $"/{nameof(GrainStateEntity<object>.GrainType)}/?" });
        foreach (var partitionKeyPath in _partitionKeyPaths)
        {
            stateContainer.IndexingPolicy.IncludedPaths.Add(new IncludedPath { Path = ToScalarIndexPath(partitionKeyPath) });
        }

        if (_options.StateFieldsToIndex != null)
        {
            foreach (var idx in _options.StateFieldsToIndex)
            {
                var path = idx.StartsWith("/", StringComparison.Ordinal) ? idx[1..] : idx;
                stateContainer.IndexingPolicy.IncludedPaths.Add(new IncludedPath { Path = $"/\"State\"/\"{path}\"/?" });
            }
        }

        const int maxRetries = 3;
        for (var retry = 0; retry <= maxRetries; ++retry)
        {
            var containerResponse = await db.CreateContainerIfNotExistsAsync(stateContainer, _options.ContainerThroughputProperties);

            if (!IsHierarchical &&
                (containerResponse.StatusCode == HttpStatusCode.OK || containerResponse.StatusCode == HttpStatusCode.Created) &&
                containerResponse.Resource.PartitionKeyPath == GRAINTYPE_PARTITION_KEY_PATH &&
                (_documentIdProvider is not DefaultDocumentIdProvider defaultProvider || defaultProvider.HasCustomPartitionKeyProvider))
            {
                throw new OrleansConfigurationException("Custom document id or partition key providers are not compatible with partition key path set to /GrainType");
            }

            if (retry == maxRetries || dbResponse.StatusCode != HttpStatusCode.Created || containerResponse.StatusCode == HttpStatusCode.Created)
            {
                break;  // Apparently some throttling logic returns HttpStatusCode.OK (not 429) when the collection wasn't created in a new DB.
            }
            await Task.Delay(1000);
        }
    }

    /// <summary>
    /// Creates the container if needed and verifies that its partition-key paths match the configured hierarchy.
    /// </summary>
    /// <remarks>
    /// A hierarchical write against a container with a different partition-key definition fails on every operation,
    /// so the mismatch is reported once at startup instead. Validation reads the existing container before creation
    /// because <c>CreateContainerIfNotExistsAsync</c> succeeds for an existing container whatever its definition.
    /// </remarks>
    private async Task InitializeHierarchicalContainer(CancellationToken cancellationToken)
    {
        var containerValidated = false;
        if (_options.IsResourceCreationEnabled)
        {
            if (_options.CleanResourcesOnInitialization)
            {
                await TryDeleteDatabase().ConfigureAwait(false);
            }
            else
            {
                containerValidated = await ValidateContainerPartitionKeyDefinitionIfExists(cancellationToken).ConfigureAwait(false);
            }

            if (!containerValidated)
            {
                await TryCreateResources().ConfigureAwait(false);
            }
        }

        if (!containerValidated)
        {
            await ValidateContainerPartitionKeyDefinition(cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task ValidateContainerPartitionKeyDefinition(CancellationToken cancellationToken)
    {
        var response = await _container.ReadContainerAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
        ValidateContainerPartitionKeyPaths(_partitionKeyPaths, response.Resource.PartitionKeyPaths, _name, _options.ContainerName);
    }

    /// <summary>
    /// Validates the existing container, returning <see langword="false"/> when the database or container does not exist.
    /// </summary>
    private async Task<bool> ValidateContainerPartitionKeyDefinitionIfExists(CancellationToken cancellationToken)
    {
        try
        {
            await ValidateContainerPartitionKeyDefinition(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (CosmosException exception) when (exception.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }
    }

    internal static void ValidateContainerPartitionKeyPaths(
        IReadOnlyList<string> configuredPaths,
        IReadOnlyList<string>? containerPaths,
        string providerName,
        string containerName)
    {
        if (containerPaths is not null && configuredPaths.SequenceEqual(containerPaths, StringComparer.Ordinal))
        {
            return;
        }

        var configuredDescription = DescribePartitionKeyDefinition(configuredPaths);
        var containerDescription = containerPaths is null
            ? "an unavailable partition-key definition"
            : DescribePartitionKeyDefinition(containerPaths);
        throw new OrleansConfigurationException(
            $"Azure Cosmos DB grain storage provider '{providerName}' is configured for {configuredDescription}, but container '{containerName}' uses {containerDescription}. The configured partition-key paths must match the existing container in number, order, and name.");
    }

    internal async ValueTask<ResolvedDocumentKey> ResolveDocumentKey(string grainType, GrainId grainId)
    {
        var documentKey = await _documentIdProvider.GetDocumentKey(grainType, grainId).ConfigureAwait(false);
        var partitionKeyValues = documentKey.PartitionKeyValues?.ToArray();
        if (partitionKeyValues is null || partitionKeyValues.Length != _partitionKeyPaths.Length)
        {
            var actualCount = partitionKeyValues?.Length ?? 0;
            throw new OrleansConfigurationException(
                $"The {nameof(IDocumentIdProvider)} for Azure Cosmos DB grain storage provider '{_name}' returned {actualCount} partition-key value(s) for grain '{grainId}', but {PartitionKeyLevelCountDescription(_partitionKeyPaths.Length)} requires {_partitionKeyPaths.Length}.");
        }

        if (!IsHierarchical)
        {
            // A null single-level value is a valid Cosmos DB partition key, and providers could return one before
            // hierarchical partition keys existed, so it is passed through unchanged.
            return new(documentKey.DocumentId, partitionKeyValues, new PartitionKey(partitionKeyValues[0]));
        }

        if (partitionKeyValues.Any(static value => value is null))
        {
            throw new OrleansConfigurationException(
                $"The {nameof(IDocumentIdProvider)} for Azure Cosmos DB grain storage provider '{_name}' returned a null hierarchical partition-key value for grain '{grainId}'. Hierarchical partition-key values must be non-null strings.");
        }

        return new(documentKey.DocumentId, partitionKeyValues, BuildHierarchicalPartitionKey(partitionKeyValues));
    }

    /// <summary>
    /// Gets a value indicating whether this provider uses hierarchical (multi-level) partition keys.
    /// Single-level providers keep the behavior that predates hierarchical partition key support.
    /// </summary>
    private bool IsHierarchical => _partitionKeyPaths.Length > 1;

    /// <summary>
    /// Formats a partition key for trace logging. Single-level keys are logged as the raw value, as before
    /// hierarchical partition keys existed; hierarchical keys use the Cosmos DB JSON form.
    /// </summary>
    private static string FormatPartitionKey(ResolvedDocumentKey documentKey) =>
        documentKey.PartitionKeyValues.Length == 1
            ? documentKey.PartitionKeyValues[0]
            : documentKey.PartitionKey.ToString();

    private static PartitionKey BuildHierarchicalPartitionKey(IEnumerable<string> partitionKeyValues)
    {
        var builder = new PartitionKeyBuilder();
        foreach (var value in partitionKeyValues)
        {
            builder.Add(value);
        }

        return builder.Build();
    }

    internal static GrainStateEntity<T> CreateEntity<T>(ResolvedDocumentKey documentKey, string grainType, T? state, string? etag)
    {
        return new GrainStateEntity<T>
        {
            ETag = etag,
            Id = documentKey.DocumentId,
            GrainType = grainType,
            State = state,
            PartitionKey = documentKey.PartitionKeyValues[0],
            PartitionKey2 = documentKey.PartitionKeyValues.Length > 1 ? documentKey.PartitionKeyValues[1] : null,
            PartitionKey3 = documentKey.PartitionKeyValues.Length > 2 ? documentKey.PartitionKeyValues[2] : null
        };
    }

    private static string[] GetPartitionKeyPaths(CosmosGrainStorageOptions options, string providerName)
    {
        if (options.PartitionKeyLevelCount is < 1 or > 3)
        {
            throw new OrleansConfigurationException(
                $"Azure Cosmos DB grain storage provider '{providerName}' has an invalid {nameof(options.PartitionKeyLevelCount)} value of {options.PartitionKeyLevelCount}. Supported values are 1, 2, and 3.");
        }

        if (options.PartitionKeyLevelCount == 1)
        {
            if (string.IsNullOrWhiteSpace(options.PartitionKeyPath))
            {
                throw new OrleansConfigurationException(
                    $"Azure Cosmos DB grain storage provider '{providerName}' has an invalid {nameof(options.PartitionKeyPath)} value.");
            }

            return [options.PartitionKeyPath];
        }

        if (!string.Equals(options.PartitionKeyPath, CosmosGrainStorageOptions.DEFAULT_PARTITION_KEY_PATH, StringComparison.Ordinal))
        {
            throw new OrleansConfigurationException(
                $"Azure Cosmos DB grain storage provider '{providerName}' cannot use a custom {nameof(options.PartitionKeyPath)} with hierarchical partition keys. Hierarchical partition keys use /PartitionKey, /PartitionKey2, and /PartitionKey3 in order.");
        }

        return HIERARCHICAL_PARTITION_KEY_PATHS[..options.PartitionKeyLevelCount];
    }

    private static string DescribePartitionKeyDefinition(IReadOnlyList<string> paths)
    {
        var mode = paths.Count == 1 ? "single-string partitioning" : $"{paths.Count}-level hierarchical partitioning";
        return $"{mode} with path(s) [{string.Join(", ", paths)}]";
    }

    private static string PartitionKeyLevelCountDescription(int levelCount) =>
        levelCount == 1 ? "single-string partitioning" : $"{levelCount}-level hierarchical partitioning";

    private async Task TryDeleteDatabase()
    {
        try
        {
            await _client.GetDatabase(_options.DatabaseName).DeleteAsync().ConfigureAwait(false);
        }
        catch (CosmosException dce) when (dce.StatusCode == HttpStatusCode.NotFound)
        {
            return;
        }
        catch (Exception ex)
        {
            LogErrorDeletingDatabase(ex);
            WrappedException.CreateAndRethrow(ex);
            throw;
        }
    }

    private static string ToScalarIndexPath(string path)
    {
        if (path.EndsWith("/?", StringComparison.Ordinal))
        {
            return path;
        }

        return path.EndsWith("/", StringComparison.Ordinal) ? $"{path}?" : $"{path}/?";
    }

    private void ResetGrainState<T>(IGrainState<T> grainState)
    {
        grainState.State = CreateInstance<T>();
        grainState.ETag = null;
        grainState.RecordExists = false;
    }

    private T CreateInstance<T>() => _activatorProvider.GetActivator<T>().Create();

    [LoggerMessage(
        Level = LogLevel.Trace,
        Message = "Reading: GrainType={GrainType} Key={Id} GrainId={GrainId} from Container={Container} with PartitionKey={PartitionKey}"
    )]
    private partial void LogTraceReadingState(string grainType, string id, GrainId grainId, string container, string partitionKey);

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Failure reading state for Grain Type {GrainType} with Id {Id}"
    )]
    private partial void LogErrorReadingState(Exception exception, string grainType, string id);

    [LoggerMessage(
        Level = LogLevel.Trace,
        Message = "Writing: GrainType={GrainType} Key={Id} GrainId={GrainId} ETag={ETag} from Container={Container} with PartitionKey={PartitionKey}"
    )]
    private partial void LogTraceWritingState(string grainType, string id, GrainId grainId, string? eTag, string container, string partitionKey);

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Failure writing state for Grain Type {GrainType} with Id {Id}"
    )]
    private partial void LogErrorWritingState(Exception exception, string grainType, string id);

    [LoggerMessage(
        Level = LogLevel.Trace,
        Message = "Clearing: GrainType={GrainType} Key={Id} GrainId={GrainId} ETag={ETag} DeleteStateOnClear={DeleteStateOnClear} from Container={Container} with PartitionKey {PartitionKey}"
    )]
    private partial void LogTraceClearingState(string grainType, string id, GrainId grainId, string? eTag, bool deleteStateOnClear, string container, string partitionKey);

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Failure clearing state for Grain Type {GrainType} with Id {Id}"
    )]
    private partial void LogErrorClearingState(Exception exception, string grainType, string id);

    [LoggerMessage(
        Level = LogLevel.Debug,
        Message = "Initializing: Name={Name} ServiceId={ServiceId} Collection={Collection} DeleteStateOnClear={DeleteStateOnClear}"
    )]
    private partial void LogDebugInit(string name, string serviceId, string collection, bool deleteStateOnClear);

    [LoggerMessage(
        Level = LogLevel.Debug,
        Message = "Initializing provider {ProviderName} of type {ProviderType} in stage {Stage} took {ElapsedMilliseconds} milliseconds"
    )]
    private partial void LogDebugInitializingProvider(string providerName, string providerType, int stage, long elapsedMilliseconds);

    [LoggerMessage(
        EventId = (int)ErrorCode.Provider_ErrorFromInit,
        Level = LogLevel.Error,
        Message = "Initialization failed for provider {ProviderName} of type {ProviderType} in stage {Stage} in {ElapsedMilliseconds} milliseconds"
    )]
    private partial void LogErrorInitializationFailed(Exception exception, string providerName, string providerType, int stage, long elapsedMilliseconds);

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Error initializing Azure Cosmos DB client for grain storage provider"
    )]
    private partial void LogErrorInitializingClient(Exception exception);

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Error deleting Azure Cosmos DB database"
    )]
    private partial void LogErrorDeletingDatabase(Exception exception);
}

internal readonly record struct ResolvedDocumentKey(
    string DocumentId,
    string[] PartitionKeyValues,
    PartitionKey PartitionKey);

/// <summary>
/// Creates configured <see cref="CosmosGrainStorage"/> instances.
/// </summary>
public static class CosmosStorageFactory
{
    /// <summary>
    /// Creates a Cosmos DB grain storage provider with the specified name.
    /// </summary>
    /// <param name="services">The service provider.</param>
    /// <param name="name">The storage provider name.</param>
    /// <returns>The configured grain storage provider.</returns>
    public static CosmosGrainStorage Create(IServiceProvider services, string name)
    {
        var optionsMonitor = services.GetRequiredService<IOptionsMonitor<CosmosGrainStorageOptions>>();
        var clusterOptions = services.GetRequiredService<IOptions<ClusterOptions>>();
        var documentIdProvider = services.GetKeyedService<IDocumentIdProvider>(name);
        if (documentIdProvider is null)
        {
#pragma warning disable CS0618 // Type or member is obsolete
            var partitionKeyProvider = services.GetKeyedService<IPartitionKeyProvider>(name)
                ?? services.GetRequiredService<IPartitionKeyProvider>();
#pragma warning restore CS0618 // Type or member is obsolete
            documentIdProvider = partitionKeyProvider is DefaultPartitionKeyProvider
                ? services.GetRequiredService<IDocumentIdProvider>()
                : new DefaultDocumentIdProvider(clusterOptions, partitionKeyProvider);
        }

        var loggerFactory = services.GetRequiredService<ILoggerFactory>();
        var activatorProvider = services.GetRequiredService<IActivatorProvider>();
        return new CosmosGrainStorage(
            name,
            optionsMonitor.Get(name),
            loggerFactory,
            services,
            clusterOptions,
            documentIdProvider,
            activatorProvider);
    }
}
