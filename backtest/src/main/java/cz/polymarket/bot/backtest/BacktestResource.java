package cz.polymarket.bot.backtest;

import com.fasterxml.jackson.annotation.JsonInclude;
import cz.polymarket.bot.backtest.data.BacktestJob;
import cz.polymarket.bot.backtest.data.BacktestRunRequest;
import cz.polymarket.bot.backtest.data.DatasetSymbolSummary;
import cz.polymarket.bot.backtest.data.ExchangeDelays;
import cz.polymarket.bot.strategy.StrategyMetadata;
import cz.polymarket.bot.backtest.service.BacktestJobManager;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.ClobLatencyMode;
import cz.polymarket.bot.engine.ClobLatencyModelConfig;
import cz.polymarket.bot.engine.HeuristicLatencyPreset;
import cz.polymarket.bot.strategy.StrategyParameterService;
import cz.polymarket.bot.strategy.StrategyParameterService.ConfiguredStrategy;
import cz.polymarket.bot.calculator.ExecutionMetrics;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import io.quarkus.logging.Log;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.openapi.annotations.Operation;
import org.eclipse.microprofile.openapi.annotations.media.Content;
import org.eclipse.microprofile.openapi.annotations.media.Schema;
import org.eclipse.microprofile.openapi.annotations.parameters.Parameter;
import org.eclipse.microprofile.openapi.annotations.parameters.RequestBody;
import org.eclipse.microprofile.openapi.annotations.responses.APIResponse;
import org.eclipse.microprofile.openapi.annotations.responses.APIResponses;
import org.eclipse.microprofile.openapi.annotations.tags.Tag;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * REST controller exposing endpoints for backtest engine status checks, strategy/dataset metadata,
 * asynchronous queued simulation job execution, live progress polling, and cooperative cancellation.
 */
@Path("/api")
@Tag(name = "Backtest Engine", description = "Backtest simulation engine status, metadata, asynchronous execution, and lifecycle controls")
public class BacktestResource {

    private final BacktestJobManager jobManager;
    private final StrategyParameterService strategyParameterService;
    private final CollectorParquetDatasetService datasetService;
    private final String defaultStrategy;
    private final String defaultStartDate;
    private final double defaultInitialCapital;
    private final long defaultNetworkLatencyMs;
    private final long defaultTakerClobLatencyMs;
    private final long defaultMakerClobLatencyMs;
    private final long defaultUserWsLatencyMs;
    private final ClobLatencyMode defaultClobLatencyMode;
    private final HeuristicLatencyPreset defaultClobLatencyPreset;
    private final double defaultMakerFeeRate;
    private final ExchangeDelays defaultExchangeDelays;

    /**
     * Constructs a new {@link BacktestResource} with injected services and default engine settings.
     *
     * @param jobManager                 orchestrator for queued asynchronous backtesting job execution
     * @param strategyParameterService   service introspecting and validating strategy parameters
     * @param datasetService             dataset discovery service for available symbols and date bounds
     * @param defaultStrategy            default trading strategy name configured in application properties
     * @param defaultStartDate           default inclusive start date ({@code yyyy-MM-dd}) configured in application properties
     * @param defaultInitialCapital     default initial capital in USD
     * @param defaultNetworkLatencyMs   default symmetric one-way network latency in milliseconds
     * @param defaultTakerClobLatencyMs default outbound Polymarket CLOB taker matching latency in milliseconds
     * @param defaultMakerClobLatencyMs default outbound Polymarket CLOB maker placement &amp; cancel latency in milliseconds
     * @param defaultUserWsLatencyMs    default additional inbound {@code /ws/user} fill push latency in milliseconds
     * @param defaultClobLatencyMode    default CLOB latency simulation mode ({@code REPLAY_WITH_HEURISTIC_FALLBACK}, {@code HEURISTIC_ONLY}, or {@code STATIC})
     * @param defaultClobLatencyPreset  default heuristic CLOB latency preset ({@code EMPIRICAL}, {@code PESSIMISTIC}, {@code SEVERE}, or {@code CUSTOM})
     * @param defaultMakerFeeRate       default maker fee rate
     * @param binanceDelayMs             default simulated Binance one-way feed delay in milliseconds
     * @param krakenDelayMs              default simulated Kraken one-way feed delay in milliseconds
     * @param coinbaseDelayMs            default simulated Coinbase one-way feed delay in milliseconds
     */
    @Inject
    public BacktestResource(
            BacktestJobManager jobManager,
            StrategyParameterService strategyParameterService,
            CollectorParquetDatasetService datasetService,
            @ConfigProperty(name = "polymarket.backtest.strategy", defaultValue = "AlmachMakerStrategy")
            String defaultStrategy,
            @ConfigProperty(name = "polymarket.backtest.from", defaultValue = "2026-10-12")
            String defaultStartDate,
            @ConfigProperty(name = "polymarket.backtest.initial-capital", defaultValue = "10000.0")
            double defaultInitialCapital,
            @ConfigProperty(name = "polymarket.backtest.network-latency-ms", defaultValue = "15")
            long defaultNetworkLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.taker-clob-latency-ms", defaultValue = "190")
            long defaultTakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.maker-clob-latency-ms", defaultValue = "10")
            long defaultMakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.user-ws-latency-ms", defaultValue = "0")
            long defaultUserWsLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.clob-latency-mode", defaultValue = "REPLAY_WITH_HEURISTIC_FALLBACK")
            String defaultClobLatencyMode,
            @ConfigProperty(name = "polymarket.backtest.clob-latency-preset", defaultValue = "EMPIRICAL")
            String defaultClobLatencyPreset,
            @ConfigProperty(name = "polymarket.backtest.maker-fee-rate", defaultValue = "0.0")
            double defaultMakerFeeRate,
            @ConfigProperty(name = "backtest.binance.delay-ms", defaultValue = "100")
            long binanceDelayMs,
            @ConfigProperty(name = "backtest.kraken.delay-ms", defaultValue = "50")
            long krakenDelayMs,
            @ConfigProperty(name = "backtest.coinbase.delay-ms", defaultValue = "50")
            long coinbaseDelayMs) {
        if (jobManager == null) {
            Log.fatal("Fatal initialization error in BacktestResource: jobManager must not be null");
            throw new NullPointerException("jobManager must not be null");
        }
        if (strategyParameterService == null) {
            Log.fatal("Fatal initialization error in BacktestResource: strategyParameterService must not be null");
            throw new NullPointerException("strategyParameterService must not be null");
        }
        if (datasetService == null) {
            Log.fatal("Fatal initialization error in BacktestResource: datasetService must not be null");
            throw new NullPointerException("datasetService must not be null");
        }
        if (defaultNetworkLatencyMs < 0L) {
            throw new IllegalArgumentException("defaultNetworkLatencyMs must be non-negative");
        }
        if (defaultTakerClobLatencyMs < 0L) {
            throw new IllegalArgumentException("defaultTakerClobLatencyMs must be non-negative");
        }
        if (defaultMakerClobLatencyMs < 0L) {
            throw new IllegalArgumentException("defaultMakerClobLatencyMs must be non-negative");
        }
        if (defaultUserWsLatencyMs < 0L) {
            throw new IllegalArgumentException("defaultUserWsLatencyMs must be non-negative");
        }
        if (!Double.isFinite(defaultMakerFeeRate)) {
            throw new IllegalArgumentException("defaultMakerFeeRate must be finite");
        }
        this.jobManager = jobManager;
        this.strategyParameterService = strategyParameterService;
        this.datasetService = datasetService;
        this.defaultStrategy = (defaultStrategy != null && !defaultStrategy.isBlank())
                ? defaultStrategy.trim()
                : "AlmachMakerStrategy";
        this.defaultStartDate = (defaultStartDate != null && !defaultStartDate.isBlank())
                ? defaultStartDate.trim()
                : "2026-10-12";
        this.defaultInitialCapital = defaultInitialCapital;
        this.defaultNetworkLatencyMs = defaultNetworkLatencyMs;
        this.defaultTakerClobLatencyMs = defaultTakerClobLatencyMs;
        this.defaultMakerClobLatencyMs = defaultMakerClobLatencyMs;
        this.defaultUserWsLatencyMs = defaultUserWsLatencyMs;
        this.defaultClobLatencyMode = ClobLatencyMode.parseOrDefault(
                defaultClobLatencyMode, ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK);
        this.defaultClobLatencyPreset = HeuristicLatencyPreset.parseOrDefault(
                defaultClobLatencyPreset, HeuristicLatencyPreset.EMPIRICAL);
        this.defaultMakerFeeRate = defaultMakerFeeRate;
        this.defaultExchangeDelays = new ExchangeDelays(binanceDelayMs, krakenDelayMs, coinbaseDelayMs);
    }

    /**
     * Returns the operational readiness status and identification of the simulation backtesting engine.
     *
     * @return engine readiness response object
     */
    @GET
    @Path("/status")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(
            summary = "Get backtest engine status",
            description = "Returns the operational readiness and identification of the in-memory simulation backtesting engine."
    )
    @APIResponse(
            responseCode = "200",
            description = "Backtest engine readiness status",
            content = @Content(schema = @Schema(implementation = BacktestStatusResponse.class))
    )
    public BacktestStatusResponse status() {
        if (Log.isDebugEnabled()) {
            Log.debug("Backtest engine status queried: READY");
        }
        return new BacktestStatusResponse("READY", "backtest", "In-Memory Simulation Engine");
    }

    /**
     * Returns available registered strategies with parameter schemas, discovered collector symbols/date bounds,
     * and default engine configuration values for the Web UI.
     *
     * @return metadata response payload
     */
    @GET
    @Path("/backtest/metadata")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(
            summary = "Get backtest metadata",
            description = "Returns available strategies with parameter metadata, discovered collector datasets, and default engine settings."
    )
    @APIResponse(
            responseCode = "200",
            description = "Metadata returned",
            content = @Content(schema = @Schema(implementation = BacktestMetadataResponse.class))
    )
    public BacktestMetadataResponse getMetadata() {
        List<StrategyMetadata> strategies = strategyParameterService.listStrategies();
        List<DatasetSymbolSummary> datasets = datasetService.discoverAvailableDatasets();
        List<String> timeframes = List.of(Timeframe.FIFTEEN_MINUTES.getCode(), Timeframe.FIVE_MINUTES.getCode());
        List<String> clobLatencyModes = List.of(
                ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK.name(),
                ClobLatencyMode.HEURISTIC_ONLY.name(),
                ClobLatencyMode.STATIC.name()
        );
        List<String> clobLatencyPresets = List.of(
                HeuristicLatencyPreset.EMPIRICAL.name(),
                HeuristicLatencyPreset.PESSIMISTIC.name(),
                HeuristicLatencyPreset.SEVERE.name(),
                HeuristicLatencyPreset.CUSTOM.name()
        );
        Map<String, Map<String, Object>> clobLatencyPresetDefaults = new LinkedHashMap<>();
        for (HeuristicLatencyPreset preset : List.of(
                HeuristicLatencyPreset.EMPIRICAL,
                HeuristicLatencyPreset.PESSIMISTIC,
                HeuristicLatencyPreset.SEVERE)) {
            clobLatencyPresetDefaults.put(
                    preset.name(),
                    ClobLatencyModelConfig.ofPreset(ClobLatencyMode.HEURISTIC_ONLY, preset, ClobLatencyModelConfig.DEFAULT_SEED)
                            .toHeuristicParamsMap());
        }
        return new BacktestMetadataResponse(
                defaultStrategy,
                "BTCUSDT",
                defaultStartDate,
                defaultInitialCapital,
                defaultNetworkLatencyMs,
                defaultTakerClobLatencyMs,
                defaultMakerClobLatencyMs,
                defaultUserWsLatencyMs,
                defaultClobLatencyMode.name(),
                defaultClobLatencyPreset.name(),
                clobLatencyModes,
                clobLatencyPresets,
                clobLatencyPresetDefaults,
                defaultMakerFeeRate,
                defaultExchangeDelays,
                timeframes,
                strategies,
                datasets
        );
    }

    /**
     * Triggers asynchronous backtest simulation execution after validating strategy, parameters,
     * dates, and engine configuration.
     *
     * @param request parameter payload containing strategy name, overrides, symbol, date range, and engine settings
     * @return HTTP 202 with job &amp; run identifiers upon successful validation and queuing, or HTTP 400 on validation error
     */
    @POST
    @Path("/backtest/run")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(
            summary = "Trigger asynchronous backtest simulation",
            description = "Validates request inputs and enqueues an asynchronous simulation job, returning HTTP 202 with assigned job and run IDs."
    )
    @RequestBody(
            description = "Parameters specifying trading strategy, parameter overrides, asset pair, date intervals, and engine settings",
            required = true,
            content = @Content(schema = @Schema(implementation = BacktestRunRequest.class))
    )
    @APIResponses({
            @APIResponse(
                    responseCode = "202",
                    description = "Backtest job successfully validated and queued for background execution",
                    content = @Content(schema = @Schema(implementation = BacktestJobSubmitResponse.class))
            ),
            @APIResponse(
                    responseCode = "400",
                    description = "Invalid request payload (unknown strategy, invalid strategy param, or invalid engine/date config)"
            )
    })
    public Response runBacktest(BacktestRunRequest request) {
        if (request == null) {
            Log.error("Cannot start backtest run: request body must not be null");
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "Request body must not be null"))
                    .build();
        }

        String resolvedStrategyName = (request.strategyName() != null && !request.strategyName().isBlank())
                ? request.strategyName().trim()
                : defaultStrategy;

        Timeframe requestedTimeframe;
        try {
            requestedTimeframe = (request.timeframe() != null && !request.timeframe().isBlank())
                    ? Timeframe.fromCode(request.timeframe().trim())
                    : null;
        } catch (IllegalArgumentException e) {
            Log.errorf("Cannot start backtest run: %s", e.getMessage());
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", e.getMessage()))
                    .build();
        }

        ConfiguredStrategy configuredStrategy;
        try {
            configuredStrategy = strategyParameterService.instantiateStrategy(
                    resolvedStrategyName, requestedTimeframe, request.strategyParams());
        } catch (IllegalArgumentException e) {
            Log.errorf("Cannot start backtest run: %s", e.getMessage());
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", e.getMessage()))
                    .build();
        }
        Timeframe timeframe = configuredStrategy.strategy().getTimeframe() != null
                ? configuredStrategy.strategy().getTimeframe()
                : Timeframe.FIFTEEN_MINUTES;

        String resolvedSymbol = (request.symbol() != null && !request.symbol().isBlank())
                ? request.symbol().trim().toUpperCase(Locale.ROOT)
                : "BTCUSDT";

        String resolvedStartDate;
        String resolvedEndDate;
        if (Boolean.TRUE.equals(request.fullRange())) {
            var boundsOpt = datasetService.resolveDateBounds(resolvedSymbol, timeframe);
            if (boundsOpt.isEmpty()) {
                String msg = "No market rows available for backtest for symbol " + resolvedSymbol
                        + " (" + timeframe.getCode() + ")";
                Log.errorf("Cannot start backtest run: %s", msg);
                return Response.status(Response.Status.BAD_REQUEST)
                        .entity(Map.of("error", msg))
                        .build();
            }
            resolvedStartDate = boundsOpt.get().minDate();
            resolvedEndDate = boundsOpt.get().maxDate();
        } else {
            resolvedStartDate = (request.startDate() != null && !request.startDate().isBlank())
                    ? request.startDate().trim()
                    : defaultStartDate;
            resolvedEndDate = (request.endDate() != null && !request.endDate().isBlank())
                    ? request.endDate().trim()
                    : LocalDate.now(ZoneOffset.UTC).toString();

            LocalDate start;
            try {
                start = LocalDate.parse(resolvedStartDate);
            } catch (DateTimeParseException e) {
                Log.errorf("Cannot start backtest run: invalid startDate format '%s'", resolvedStartDate);
                return Response.status(Response.Status.BAD_REQUEST)
                        .entity(Map.of("error", "Invalid startDate format: " + resolvedStartDate))
                        .build();
            }

            LocalDate end;
            try {
                end = LocalDate.parse(resolvedEndDate);
            } catch (DateTimeParseException e) {
                Log.errorf("Cannot start backtest run: invalid endDate format '%s'", resolvedEndDate);
                return Response.status(Response.Status.BAD_REQUEST)
                        .entity(Map.of("error", "Invalid endDate format: " + resolvedEndDate))
                        .build();
            }

            if (start.isAfter(end)) {
                Log.errorf("Cannot start backtest run: startDate %s must not be after endDate %s",
                        resolvedStartDate, resolvedEndDate);
                return Response.status(Response.Status.BAD_REQUEST)
                        .entity(Map.of("error", "startDate must not be after endDate"))
                        .build();
            }
        }

        if (request.initialCapital() != null && (Double.isNaN(request.initialCapital()) || Double.isInfinite(request.initialCapital()) || request.initialCapital() <= 0)) {
            Log.errorf("Cannot start backtest run: initialCapital must be greater than 0 (received %s)",
                    request.initialCapital());
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "initialCapital must be greater than 0"))
                    .build();
        }

        if (request.networkLatencyMs() != null && request.networkLatencyMs() < 0L) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "networkLatencyMs must be non-negative"))
                    .build();
        }
        if (request.takerClobLatencyMs() != null && request.takerClobLatencyMs() < 0L) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "takerClobLatencyMs must be non-negative"))
                    .build();
        }
        if (request.maxTakerClobLatencyMs() != null && request.maxTakerClobLatencyMs() < 0L) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "maxTakerClobLatencyMs must be non-negative"))
                    .build();
        }
        if (request.makerClobLatencyMs() != null && request.makerClobLatencyMs() < 0L) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "makerClobLatencyMs must be non-negative"))
                    .build();
        }
        if (request.userWsLatencyMs() != null && request.userWsLatencyMs() < 0L) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "userWsLatencyMs must be non-negative"))
                    .build();
        }
        ClobLatencyModelConfig resolvedLatencyModel;
        try {
            ClobLatencyMode reqMode = ClobLatencyMode.parseOrDefault(request.clobLatencyMode(), defaultClobLatencyMode);
            HeuristicLatencyPreset reqPreset = HeuristicLatencyPreset.parseOrDefault(
                    request.clobLatencyPreset(), defaultClobLatencyPreset);
            resolvedLatencyModel = ClobLatencyModelConfig.resolve(reqMode, reqPreset, request.clobLatencyParams());
        } catch (IllegalArgumentException e) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", e.getMessage()))
                    .build();
        }
        if (request.makerFeeRate() != null) {
            try {
                PolymarketFeeSchedule.validateMakerFeeRate(request.makerFeeRate());
            } catch (IllegalArgumentException e) {
                return Response.status(Response.Status.BAD_REQUEST)
                        .entity(Map.of("error", e.getMessage()))
                        .build();
            }
        }
        if (request.binanceDelayMs() != null && request.binanceDelayMs() < 0L) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "binanceDelayMs must be non-negative"))
                    .build();
        }
        if (request.krakenDelayMs() != null && request.krakenDelayMs() < 0L) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "krakenDelayMs must be non-negative"))
                    .build();
        }
        if (request.coinbaseDelayMs() != null && request.coinbaseDelayMs() < 0L) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "coinbaseDelayMs must be non-negative"))
                    .build();
        }

        CollectorParquetDatasetService.DatasetValidationResult validation =
                datasetService.validateDatasetCompleteness(resolvedSymbol, timeframe, resolvedStartDate, resolvedEndDate);
        if (!validation.valid()) {
            Log.errorf("Cannot start backtest run: %s", validation.errorMessage());
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", validation.errorMessage(), "missing", validation.missingItems()))
                    .build();
        }

        String explicitLabel = (request.label() != null && !request.label().isBlank())
                ? request.label().trim()
                : null;
        String displayLabel = explicitLabel != null
                ? explicitLabel
                : resolvedStrategyName + " [" + timeframe.getCode() + "] (" + resolvedStartDate + " .. " + resolvedEndDate + ")";

        BacktestRunRequest resolvedRequest = new BacktestRunRequest(
                explicitLabel,
                resolvedStrategyName,
                resolvedSymbol,
                timeframe.getCode(),
                resolvedStartDate,
                resolvedEndDate,
                Boolean.TRUE.equals(request.fullRange()),
                request.initialCapital(),
                request.networkLatencyMs(),
                request.takerClobLatencyMs(),
                request.maxTakerClobLatencyMs(),
                request.makerClobLatencyMs(),
                request.userWsLatencyMs(),
                resolvedLatencyModel.mode().name(),
                resolvedLatencyModel.preset().name(),
                resolvedLatencyModel.mode() == ClobLatencyMode.STATIC
                        ? Map.of()
                        : resolvedLatencyModel.toHeuristicParamsMap(),
                request.makerFeeRate(),
                request.binanceDelayMs(),
                request.krakenDelayMs(),
                request.coinbaseDelayMs(),
                request.strategyParams(),
                Boolean.TRUE.equals(request.forceNewRun()),
                Boolean.TRUE.equals(request.overwriteExistingDays())
        );
        BacktestJob job = jobManager.submitJob(resolvedRequest);
        if (Log.isInfoEnabled()) {
            Log.infof("Accepted backtest run request: jobId=%s, runId=%s, strategy=%s, symbol=%s, timeframe=%s",
                    job.jobId(), job.runId(), resolvedStrategyName, resolvedSymbol, timeframe.getCode());
        }

        BacktestJobSubmitResponse response = new BacktestJobSubmitResponse(
                job.jobId(),
                job.runId(),
                job.status().name(),
                displayLabel,
                resolvedStrategyName,
                resolvedSymbol,
                timeframe.getCode(),
                job.createdAt().toString()
        );
        return Response.status(Response.Status.ACCEPTED).entity(response).build();
    }

    /**
     * Retrieves the current progress, execution status, and summary metrics of a backtest simulation job.
     *
     * @param jobId UUID string identifying the backtest job
     * @return HTTP 200 with job status and progress, or HTTP 404 if not found
     */
    @GET
    @Path("/backtest/run/{jobId}")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(
            summary = "Get backtest job status",
            description = "Returns current progress and lifecycle state for a specific backtest job."
    )
    @APIResponses({
            @APIResponse(
                    responseCode = "200",
                    description = "Backtest job found and status returned",
                    content = @Content(schema = @Schema(implementation = BacktestJobStatusResponse.class))
            ),
            @APIResponse(
                    responseCode = "404",
                    description = "Backtest job ID not found"
            )
    })
    public Response getJobStatus(
            @Parameter(description = "UUID of the backtest job", required = true, examples = @org.eclipse.microprofile.openapi.annotations.media.ExampleObject(value = "a1b2c3d4-..."))
            @PathParam("jobId") String jobId
    ) {
        return jobManager.getJob(jobId)
                .map(job -> Response.ok(toJobStatusResponse(job)).build())
                .orElseGet(() -> {
                    Log.warnf("Requested backtest job not found: %s", jobId);
                    return Response.status(Response.Status.NOT_FOUND)
                            .entity(Map.of("error", "Job not found: " + jobId))
                            .build();
                });
    }

    /**
     * Lists all queued, active, and recent backtest simulation jobs ordered newest first.
     *
     * @return list of {@link BacktestJobStatusResponse}
     */
    @GET
    @Path("/backtest/jobs")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(
            summary = "List backtest jobs",
            description = "Returns queued, active, completed, failed, and cancelled backtest jobs ordered newest first."
    )
    public List<BacktestJobStatusResponse> listJobs() {
        return jobManager.listJobs().stream()
                .map(BacktestResource::toJobStatusResponse)
                .toList();
    }

    /**
     * Requests cancellation of a queued or currently running backtest job.
     *
     * @param jobId UUID string identifying the backtest job
     * @return HTTP 200 with updated job status, or HTTP 404 if not found
     */
    @POST
    @Path("/backtest/run/{jobId}/cancel")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(
            summary = "Cancel a backtest job",
            description = "Cancels a queued job immediately or signals cooperative cancellation for an active job."
    )
    @APIResponses({
            @APIResponse(
                    responseCode = "200",
                    description = "Cancellation processed",
                    content = @Content(schema = @Schema(implementation = BacktestJobStatusResponse.class))
            ),
            @APIResponse(
                    responseCode = "404",
                    description = "Backtest job ID not found"
            )
    })
    public Response cancelJob(@PathParam("jobId") String jobId) {
        return jobManager.cancelJob(jobId)
                .map(job -> Response.ok(toJobStatusResponse(job)).build())
                .orElseGet(() -> Response.status(Response.Status.NOT_FOUND)
                        .entity(Map.of("error", "Job not found: " + jobId))
                        .build());
    }

    private static BacktestJobStatusResponse toJobStatusResponse(BacktestJob job) {
        Integer totalMarkets;
        if (job.result() != null) {
            totalMarkets = job.result().totalMarkets();
        } else if (job.totalMarkets() > 0) {
            totalMarkets = job.totalMarkets();
        } else {
            totalMarkets = null;
        }
        Integer tradeCount = (job.result() != null && job.result().trades() != null)
                ? job.result().trades().size()
                : null;
        PerformanceMetrics metrics = (job.result() != null) ? job.result().metrics() : null;
        ExecutionMetrics executionMetrics = (job.result() != null) ? job.result().executionMetrics() : null;
        String completedAtStr = (job.completedAt() != null) ? job.completedAt().toString() : null;
        Long durationMs = job.durationMs() > 0 ? job.durationMs() : null;

        if (Log.isDebugEnabled()) {
            Log.debugf("Queried backtest job %s: status=%s, totalMarkets=%s, tradeCount=%s",
                    job.jobId(), job.status(), totalMarkets, tradeCount);
        }

        String resolvedTimeframe;
        if (job.result() != null && job.result().config() != null && job.result().config().timeframe() != null) {
            resolvedTimeframe = job.result().config().timeframe();
        } else if (job.request().timeframe() != null && !job.request().timeframe().isBlank()) {
            resolvedTimeframe = job.request().timeframe();
        } else {
            resolvedTimeframe = Timeframe.FIFTEEN_MINUTES.getCode();
        }

        return new BacktestJobStatusResponse(
                job.jobId(),
                job.runId(),
                job.label(),
                job.status().name(),
                job.request().strategyName(),
                job.request().symbol() != null ? job.request().symbol() : "BTCUSDT",
                resolvedTimeframe,
                job.error(),
                job.createdAt().toString(),
                completedAtStr,
                durationMs,
                job.totalDays(),
                job.completedDays(),
                totalMarkets,
                job.completedMarkets(),
                job.currentDate(),
                job.progressPct(),
                job.mergedIntoExisting(),
                job.skippedDays(),
                tradeCount,
                metrics,
                executionMetrics
        );
    }

    /**
     * Response payload representing the operational readiness status of the backtesting engine.
     */
    @Schema(name = "BacktestStatusResponse", description = "Readiness status of the backtesting engine.")
    public record BacktestStatusResponse(
            @Schema(description = "Engine status", examples = "READY")
            String status,
            @Schema(description = "Submodule name", examples = "backtest")
            String module,
            @Schema(description = "Simulation engine description", examples = "In-Memory Simulation Engine")
            String engine
    ) {}

    /**
     * Metadata payload describing available strategies, datasets, and default engine settings.
     */
    @Schema(name = "BacktestMetadataResponse", description = "Available strategies, datasets, and engine defaults.")
    public record BacktestMetadataResponse(
            String defaultStrategy,
            String defaultSymbol,
            String defaultStartDate,
            double defaultInitialCapital,
            long defaultNetworkLatencyMs,
            long defaultTakerClobLatencyMs,
            long defaultMakerClobLatencyMs,
            long defaultUserWsLatencyMs,
            String defaultClobLatencyMode,
            String defaultClobLatencyPreset,
            List<String> clobLatencyModes,
            List<String> clobLatencyPresets,
            Map<String, Map<String, Object>> clobLatencyPresetDefaults,
            double defaultMakerFeeRate,
            ExchangeDelays defaultExchangeDelays,
            List<String> timeframes,
            List<StrategyMetadata> strategies,
            List<DatasetSymbolSummary> datasets
    ) {}

    /**
     * Response payload returned when an asynchronous backtest simulation job is accepted and queued.
     */
    @Schema(name = "BacktestJobSubmitResponse", description = "Response returned when a backtest simulation job is accepted.")
    public record BacktestJobSubmitResponse(
            @Schema(description = "Unique identifier of the backtest job", examples = "a1b2c3d4-...")
            String jobId,
            @Schema(description = "Persistent run identifier stored in DuckDB", examples = "f1e2d3c4-...")
            String runId,
            @Schema(description = "Initial lifecycle status of the job", examples = "QUEUED")
            String status,
            @Schema(description = "Human-readable run label")
            String label,
            @Schema(description = "Trading strategy to evaluate", examples = "AlmachMakerStrategy")
            String strategyName,
            @Schema(description = "Cryptocurrency symbol evaluated", examples = "BTCUSDT")
            String symbol,
            @Schema(description = "Candle timeframe evaluated", examples = "5m")
            String timeframe,
            @Schema(description = "Timestamp when the job was accepted", examples = "2026-10-09T12:00:00Z")
            String createdAt
    ) {}

    /**
     * Response payload returning current progress, lifecycle status, and summary metrics for a backtest job.
     */
    @Schema(name = "BacktestJobStatusResponse", description = "Current progress, lifecycle status, and results of a backtest job.")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record BacktestJobStatusResponse(
            String jobId,
            String runId,
            String label,
            String status,
            String strategyName,
            String symbol,
            String timeframe,
            String error,
            String createdAt,
            String completedAt,
            Long durationMs,
            int totalDays,
            int completedDays,
            Integer totalMarkets,
            int completedMarkets,
            String currentDate,
            double progressPct,
            boolean mergedIntoExisting,
            int skippedDays,
            Integer tradeCount,
            PerformanceMetrics metrics,
            ExecutionMetrics executionMetrics
    ) {}
}
