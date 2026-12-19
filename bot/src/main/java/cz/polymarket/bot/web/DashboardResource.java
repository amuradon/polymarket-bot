package cz.polymarket.bot.web;

import cz.polymarket.bot.collector.DataCollectorService;
import cz.polymarket.bot.engine.StrategyMode;
import cz.polymarket.bot.engine.StrategyTradingEngine;
import cz.polymarket.bot.monitoring.ClobLatencyProbeService;
import cz.polymarket.bot.monitoring.OrderLatencyTracker;
import cz.polymarket.bot.service.RuntimeCoordinator;
import cz.polymarket.bot.storage.TradeHistoryRepository;
import cz.polymarket.bot.strategy.StrategyMetadata;
import cz.polymarket.bot.strategy.StrategyParameterService;
import io.quarkus.qute.Location;
import io.quarkus.qute.Template;
import io.quarkus.qute.TemplateInstance;
import io.smallrye.common.annotation.Blocking;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Unified REST and Web Dashboard resource for multi-strategy, multi-timeframe Polymarket Bot operations.
 * Exposes Qute dashboard HTML ({@code GET /}), composite status/health/telemetry/collector endpoints,
 * shared strategy catalog metadata ({@code GET /api/strategies/catalog}), full strategy instance CRUD
 * and mode control ({@code /api/strategies/**}), per-strategy and global order cancellation
 * ({@code POST /api/orders/cancel-all}), and cooperative restart controls ({@code /api/deploy/*}).
 */
@Path("/")
@Blocking
@ApplicationScoped
public class DashboardResource {

    private final RuntimeCoordinator coordinator;
    private final StrategyTradingEngine tradingEngine;
    private final StrategyParameterService strategyParameterService;
    private final DataCollectorService collectorService;
    private final TradeHistoryRepository tradeHistoryRepository;
    private final OrderLatencyTracker orderLatencyTracker;
    private final ClobLatencyProbeService latencyProbeService;
    private final Template dashboardTemplate;
    private final long assetVersion = System.currentTimeMillis();

    /**
     * Constructs the unified dashboard REST resource.
     *
     * @param coordinator              runtime coordinator
     * @param tradingEngine            multi-strategy trading engine
     * @param strategyParameterService shared strategy metadata &amp; instantiation service
     * @param collectorService         Data Collector orchestrator service
     * @param tradeHistoryRepository   per-instance mode-isolated trade history repository
     * @param orderLatencyTracker      central CLOB order &amp; probe latency tracker
     * @param latencyProbeService      10-second CLOB latency probe scheduler
     * @param dashboardTemplate        Qute HTML dashboard template ({@code dashboard.html})
     */
    @Inject
    public DashboardResource(
            RuntimeCoordinator coordinator,
            StrategyTradingEngine tradingEngine,
            StrategyParameterService strategyParameterService,
            DataCollectorService collectorService,
            TradeHistoryRepository tradeHistoryRepository,
            OrderLatencyTracker orderLatencyTracker,
            ClobLatencyProbeService latencyProbeService,
            @Location("dashboard.html") Template dashboardTemplate) {
        if (coordinator == null || tradingEngine == null || strategyParameterService == null
                || collectorService == null || tradeHistoryRepository == null
                || orderLatencyTracker == null || latencyProbeService == null
                || dashboardTemplate == null) {
            throw new IllegalArgumentException("DashboardResource dependencies cannot be null");
        }
        this.coordinator = coordinator;
        this.tradingEngine = tradingEngine;
        this.strategyParameterService = strategyParameterService;
        this.collectorService = collectorService;
        this.tradeHistoryRepository = tradeHistoryRepository;
        this.orderLatencyTracker = orderLatencyTracker;
        this.latencyProbeService = latencyProbeService;
        this.dashboardTemplate = dashboardTemplate;
    }

    /**
     * Renders the unified multi-strategy, multi-timeframe HTML dashboard.
     *
     * @return rendered {@link TemplateInstance}
     */
    @GET
    @Produces(MediaType.TEXT_HTML)
    public TemplateInstance getDashboard() {
        return dashboardTemplate
                .data("status", coordinator.getStatus())
                .data("assetVersion", assetVersion);
    }

    /**
     * Returns the unified composite {@link StatusDto} snapshot.
     *
     * @return HTTP 200 with {@link StatusDto}
     */
    @GET
    @Path("/api/status")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getStatus() {
        return Response.ok(coordinator.getStatus()).build();
    }

    /**
     * Evaluates health across Data Collector and active strategy pipelines.
     *
     * @return HTTP 200 when healthy or HTTP 503 when unhealthy
     */
    @GET
    @Path("/api/health")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getHealth() {
        HealthDto health = coordinator.evaluateHealth();
        Response.Status code = health.healthy() ? Response.Status.OK : Response.Status.SERVICE_UNAVAILABLE;
        return Response.status(code).entity(health).build();
    }

    /**
     * Returns OS TCP buffer, JVM ZGC, 4-core CPU utilization, execution latency, and stream telemetry.
     *
     * @return HTTP 200 with {@link TelemetryDto}
     */
    @GET
    @Path("/api/telemetry")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getTelemetry() {
        return Response.ok(tradingEngine.getTelemetry()).build();
    }

    /**
     * Queries current-day Polymarket CLOB order and probe latency samples with CloudWatch-style
     * time-window filtering, percentile aggregation, and per-category summary KPIs.
     *
     * @param fromMs    optional UTC epoch window start in milliseconds
     * @param toMs      optional UTC epoch window end in milliseconds
     * @param source    source filter ({@code "ALL"}, {@code "PROBE"}, or {@code "LIVE_ORDER"})
     * @param timeframe timeframe filter ({@code "ALL"}, {@code "5m"}, or {@code "15m"})
     * @param stat      aggregation statistic ({@code "RAW"}, {@code "AVG"}, {@code "P50"}, {@code "P95"}, {@code "P99"}, or {@code "MAX"})
     * @param bucketSec optional time-bucket size in seconds ({@code 0} for raw or auto-bucketed)
     * @return HTTP 200 with {@link OrderLatencyQueryDto}
     */
    @GET
    @Path("/api/telemetry/order-latency")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getOrderLatencyTelemetry(
            @QueryParam("fromMs") Long fromMs,
            @QueryParam("toMs") Long toMs,
            @QueryParam("source") String source,
            @QueryParam("timeframe") String timeframe,
            @QueryParam("stat") String stat,
            @QueryParam("bucketSec") Integer bucketSec) {
        int resolvedBucket = bucketSec != null ? Math.max(0, bucketSec) : 0;
        OrderLatencyQueryDto dto = orderLatencyTracker.query(
                fromMs,
                toMs,
                source,
                timeframe,
                stat,
                resolvedBucket,
                latencyProbeService.isEnabled(),
                latencyProbeService.getProbeIntervalSec(),
                latencyProbeService.isOrderProbesTripped(),
                latencyProbeService.getOrderProbesTripReason()
        );
        return Response.ok(dto).build();
    }

    /**
     * Toggles the 10-second automated CLOB latency probe loop at runtime.
     *
     * @param enabled desired probe state ({@code true} or {@code false}); when omitted, toggles current state
     * @return HTTP 200 with updated probe state
     */
    @POST
    @Path("/api/telemetry/order-latency/probe")
    @Produces(MediaType.APPLICATION_JSON)
    public Response setOrderLatencyProbeEnabled(@QueryParam("enabled") Boolean enabled) {
        boolean target = enabled != null ? enabled : !latencyProbeService.isEnabled();
        latencyProbeService.setEnabled(target);
        return Response.ok(Map.of(
                "enabled", latencyProbeService.isEnabled(),
                "intervalSec", latencyProbeService.getProbeIntervalSec(),
                "orderTripped", latencyProbeService.isOrderProbesTripped(),
                "tripReason", latencyProbeService.getOrderProbesTripReason()
        )).build();
    }

    /**
     * Returns Data Collector subsystem health and storage status.
     *
     * @return HTTP 200 when healthy or HTTP 503 when unhealthy
     */
    @GET
    @Path("/api/collector/status")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getCollectorStatus() {
        CollectorStatusDto collectorStatus = collectorService.getStatus();
        Response.Status code = collectorStatus.healthy() ? Response.Status.OK : Response.Status.SERVICE_UNAVAILABLE;
        return Response.status(code).entity(collectorStatus).build();
    }

    /**
     * Returns all available strategy implementations and their configurable parameter schemas.
     *
     * @return HTTP 200 with list of {@link StrategyMetadata}
     */
    @GET
    @Path("/api/strategies/catalog")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getStrategyCatalog() {
        return Response.ok(strategyParameterService.listStrategies()).build();
    }

    /**
     * Lists all configured strategy instances and their live/paper runtime state.
     *
     * @return HTTP 200 with list of {@link StrategyInstanceStatusDto}
     */
    @GET
    @Path("/api/strategies")
    @Produces(MediaType.APPLICATION_JSON)
    public Response listInstances() {
        return Response.ok(tradingEngine.getInstanceStatuses()).build();
    }

    /**
     * Returns full runtime state for a single strategy instance.
     *
     * @param id unique strategy instance ID
     * @return HTTP 200 with {@link StrategyInstanceStatusDto} or HTTP 404 if unknown
     */
    @GET
    @Path("/api/strategies/{id}")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getInstance(@PathParam("id") String id) {
        try {
            return Response.ok(tradingEngine.getInstanceStatus(id)).build();
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Creates and optionally activates a new strategy instance.
     *
     * @param request instance creation specification
     * @return HTTP 201 with created {@link StrategyInstanceStatusDto}, or HTTP 400 on invalid config
     */
    @POST
    @Path("/api/strategies")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response createInstance(StrategyInstanceRequestDto request) {
        try {
            StrategyInstanceStatusDto created = tradingEngine.createInstance(request);
            return Response.status(Response.Status.CREATED).entity(created).build();
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.BAD_REQUEST, e.getMessage());
        } catch (IllegalStateException e) {
            return errorResponse(Response.Status.CONFLICT, e.getMessage());
        }
    }

    /**
     * Updates configuration, timeframe, or parameters of a stopped ({@code OFF}) strategy instance.
     *
     * @param id      strategy instance ID
     * @param request updated configuration
     * @return HTTP 200 with updated {@link StrategyInstanceStatusDto}, HTTP 409 if not {@code OFF}, or HTTP 400/404
     */
    @PUT
    @Path("/api/strategies/{id}")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response updateInstance(@PathParam("id") String id, StrategyInstanceRequestDto request) {
        try {
            return Response.ok(tradingEngine.updateInstance(id, request)).build();
        } catch (IllegalStateException e) {
            return errorResponse(Response.Status.CONFLICT, e.getMessage());
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.BAD_REQUEST, e.getMessage());
        }
    }

    /**
     * Deletes a stopped ({@code OFF}) strategy instance and removes its persisted trade history.
     *
     * @param id strategy instance ID
     * @return HTTP 200 confirmation JSON, HTTP 409 if not {@code OFF}, or HTTP 404 if unknown
     */
    @DELETE
    @Path("/api/strategies/{id}")
    @Produces(MediaType.APPLICATION_JSON)
    public Response deleteInstance(@PathParam("id") String id) {
        try {
            tradingEngine.deleteInstance(id);
            return Response.ok(Map.of("deleted", true, "instanceId", id)).build();
        } catch (IllegalStateException e) {
            return errorResponse(Response.Status.CONFLICT, e.getMessage());
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Switches a strategy instance's operating mode ({@code LIVE}, {@code PAPER}, or {@code OFF}).
     * Switching to {@code OFF} immediately cancels all orders belonging only to this instance.
     *
     * @param id      strategy instance ID
     * @param request target mode body
     * @return HTTP 200 with updated {@link StrategyInstanceStatusDto}
     */
    @POST
    @Path("/api/strategies/{id}/mode")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response switchInstanceMode(@PathParam("id") String id, InstanceModeSwitchRequestDto request) {
        if (request == null || request.mode() == null || request.mode().isBlank()) {
            return errorResponse(Response.Status.BAD_REQUEST, "Missing 'mode' in request body (expected LIVE, PAPER, or OFF)");
        }
        StrategyMode targetMode;
        try {
            targetMode = StrategyMode.parse(request.mode());
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.BAD_REQUEST, e.getMessage());
        }
        try {
            StrategyInstanceStatusDto updated = tradingEngine.switchInstanceMode(
                    id, targetMode, Instant.now().getEpochSecond());
            return Response.ok(updated).build();
        } catch (IllegalStateException e) {
            return errorResponse(Response.Status.CONFLICT, e.getMessage());
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Cancels all active orders belonging strictly to {@code id} (via Polymarket {@code DELETE /orders} in {@code LIVE}).
     *
     * @param id strategy instance ID
     * @return HTTP 200 with {@link CancelResultDto}
     */
    @POST
    @Path("/api/strategies/{id}/cancel-all")
    @Produces(MediaType.APPLICATION_JSON)
    public Response cancelInstanceOrders(@PathParam("id") String id) {
        try {
            return Response.ok(tradingEngine.cancelInstanceOrders(id)).build();
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Cancels a single order belonging to {@code id}.
     *
     * @param id            strategy instance ID
     * @param clientOrderId client order identifier
     * @return HTTP 200 with {@link CancelResultDto}
     */
    @POST
    @Path("/api/strategies/{id}/orders/{clientOrderId}/cancel")
    @Produces(MediaType.APPLICATION_JSON)
    public Response cancelInstanceOrder(
            @PathParam("id") String id,
            @PathParam("clientOrderId") String clientOrderId) {
        try {
            return Response.ok(tradingEngine.cancelInstanceOrder(id, clientOrderId)).build();
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Resets simulated account balance/positions and clears persisted trade history for a {@code PAPER}
     * strategy instance. Rejects {@code LIVE} instances with HTTP 409 Conflict.
     *
     * @param id strategy instance ID
     * @return HTTP 200 with updated {@link StrategyInstanceStatusDto}, HTTP 409 for {@code LIVE}, or HTTP 404 if unknown
     */
    @POST
    @Path("/api/strategies/{id}/reset")
    @Produces(MediaType.APPLICATION_JSON)
    public Response resetInstance(@PathParam("id") String id) {
        try {
            return Response.ok(tradingEngine.resetInstance(id, true)).build();
        } catch (IllegalStateException e) {
            return errorResponse(Response.Status.CONFLICT, e.getMessage());
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Returns open positions for a single strategy instance.
     *
     * @param id strategy instance ID
     * @return HTTP 200 with list of positions
     */
    @GET
    @Path("/api/strategies/{id}/positions")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getInstancePositions(@PathParam("id") String id) {
        try {
            return Response.ok(tradingEngine.getInstancePositions(id)).build();
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Returns active open/in-flight orders for a single strategy instance.
     *
     * @param id strategy instance ID
     * @return HTTP 200 with list of open orders
     */
    @GET
    @Path("/api/strategies/{id}/orders")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getInstanceOrders(@PathParam("id") String id) {
        try {
            return Response.ok(tradingEngine.getInstanceOpenOrders(id)).build();
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Returns isolated trading performance metrics for a strategy instance without lazily initializing storage.
     *
     * @param id strategy instance ID
     * @return HTTP 200 with {@code PerformanceMetrics}
     */
    @GET
    @Path("/api/strategies/{id}/metrics")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getInstanceMetrics(@PathParam("id") String id) {
        try {
            StrategyInstanceStatusDto status = tradingEngine.getInstanceStatus(id);
            return Response.ok(tradeHistoryRepository.getMetricsReadOnly(
                    id, status.config().executionMode(), status.config().allocatedCapitalUsd())).build();
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Returns isolated trade history for a strategy instance without lazily initializing storage.
     *
     * @param id strategy instance ID
     * @return HTTP 200 with {@code List<TradeRecord>}
     */
    @GET
    @Path("/api/strategies/{id}/trades")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getInstanceTrades(@PathParam("id") String id) {
        try {
            StrategyInstanceStatusDto status = tradingEngine.getInstanceStatus(id);
            return Response.ok(tradeHistoryRepository.getTradesReadOnly(
                    id, status.config().executionMode(), status.config().allocatedCapitalUsd())).build();
        } catch (IllegalArgumentException e) {
            return errorResponse(Response.Status.NOT_FOUND, e.getMessage());
        }
    }

    /**
     * Emergency Global Cancel All across all active {@code LIVE} and {@code PAPER} strategy instances
     * ({@code DELETE /cancel-all} + all simulated books).
     *
     * @return HTTP 200 with {@link CancelResultDto}
     */
    @POST
    @Path("/api/orders/cancel-all")
    @Produces(MediaType.APPLICATION_JSON)
    public Response cancelAllGlobalOrders() {
        return Response.ok(tradingEngine.cancelAllGlobalOrders()).build();
    }

    /**
     * Initiates cooperative graceful restart across all running strategies.
     *
     * @return HTTP 200 with {@link RestartStatusDto}
     */
    @POST
    @Path("/api/deploy/prepare-restart")
    @Produces(MediaType.APPLICATION_JSON)
    public Response prepareRestart() {
        return Response.ok(tradingEngine.prepareRestart()).build();
    }

    /**
     * Returns current cooperative restart readiness across all instances ({@code readyForRestart == true} when
     * every active strategy has reached {@code WAITING_FOR_RESTART} with zero open orders and zero in-flight HTTP calls).
     *
     * @return HTTP 200 with {@link RestartStatusDto}
     */
    @GET
    @Path("/api/deploy/restart-status")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getRestartStatus() {
        return Response.ok(tradingEngine.getRestartStatus()).build();
    }

    /**
     * Aborts an in-progress cooperative restart handshake and resumes paused strategy instances.
     *
     * @return HTTP 200 with {@link RestartStatusDto}
     */
    @POST
    @Path("/api/deploy/cancel-restart")
    @Produces(MediaType.APPLICATION_JSON)
    public Response cancelRestart() {
        return Response.ok(tradingEngine.cancelRestart()).build();
    }

    private static Response errorResponse(Response.Status status, String message) {
        return Response.status(status)
                .entity(Map.of("error", message != null ? message : status.getReasonPhrase()))
                .build();
    }
}
