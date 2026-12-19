(function () {
    "use strict";

    var PRESET_DURATIONS_MS = {
        "1m": 60 * 1000,
        "5m": 5 * 60 * 1000,
        "15m": 15 * 60 * 1000,
        "1h": 60 * 60 * 1000,
        "3h": 3 * 60 * 60 * 1000,
        "6h": 6 * 60 * 60 * 1000,
        "today": 0
    };

    var SERIES_CONFIG = {
        MAKER_PLACE: { label: "Maker Place", color: "#3b82f6", color15m: "#60a5fa" },
        MAKER_CANCEL: { label: "Maker Cancel", color: "#f59e0b", color15m: "#fbbf24" },
        TAKER_ORDER: { label: "Taker (FOK/FAK)", color: "#a855f7", color15m: "#d8b4fe" },
        BASELINE_HEARTBEAT: { label: "Heartbeat (L2)", color: "#10b981" },
        BASELINE_TIME: { label: "GET /time (Edge)", color: "#94a3b8" },
        WS_ACK_MAKER: { label: "/ws/user Ack (Place)", color: "#38bdf8", color15m: "#7dd3fc" },
        WS_ACK_CANCEL: { label: "/ws/user Ack (Cancel)", color: "#fb923c", color15m: "#fdba74" }
    };

    var state = {
        preset: "15m",
        stat: "RAW",
        source: "ALL",
        timeframe: "ALL",
        metricView: "TOTAL",
        liveFollow: true,
        customFromMs: null,
        customToMs: null,
        probeEnabled: true,
        probeOrderTripped: false,
        probeTripReason: "",
        legendSelected: {},
        mainChart: null,
        appChart: null,
        pollTimer: null,
        zoomDebounceTimer: null,
        isFetching: false,
        suppressZoomEvent: false
    };

    function fmtMs(val) {
        if (val === null || val === undefined || !Number.isFinite(Number(val))) {
            return "--";
        }
        var n = Number(val);
        return n >= 100 ? n.toFixed(0) + " ms" : n.toFixed(1) + " ms";
    }

    function fmtTime(tsMs) {
        var d = new Date(tsMs);
        var hh = String(d.getHours()).padStart(2, "0");
        var mm = String(d.getMinutes()).padStart(2, "0");
        var ss = String(d.getSeconds()).padStart(2, "0");
        return hh + ":" + mm + ":" + ss;
    }

    function escapeHtml(text) {
        if (text === null || text === undefined) {
            return "";
        }
        return String(text)
            .replace(/&/g, "&amp;")
            .replace(/</g, "&lt;")
            .replace(/>/g, "&gt;")
            .replace(/"/g, "&quot;");
    }

    function computeWindowBounds() {
        var nowMs = Date.now();
        if (!state.liveFollow && state.customFromMs !== null && state.customToMs !== null) {
            return { fromMs: state.customFromMs, toMs: state.customToMs };
        }
        var nowDate = new Date(nowMs);
        var todayUtcStart = Date.UTC(nowDate.getUTCFullYear(), nowDate.getUTCMonth(), nowDate.getUTCDate(), 0, 0, 0, 0);
        if (state.preset === "today") {
            return { fromMs: todayUtcStart, toMs: nowMs };
        }
        var dur = PRESET_DURATIONS_MS[state.preset] || PRESET_DURATIONS_MS["15m"];
        return { fromMs: Math.max(todayUtcStart, nowMs - dur), toMs: nowMs };
    }

    function defaultBucketForSpan(spanMs, stat) {
        if (stat === "RAW") {
            return 0;
        }
        if (spanMs <= 5 * 60 * 1000) {
            return 10;
        }
        if (spanMs <= 30 * 60 * 1000) {
            return 30;
        }
        if (spanMs <= 3 * 3600 * 1000) {
            return 60;
        }
        return 300;
    }

    function updateToolbarUi() {
        var presetButtons = document.querySelectorAll("[data-latency-preset]");
        for (var i = 0; i < presetButtons.length; i++) {
            var btn = presetButtons[i];
            var active = state.liveFollow && btn.getAttribute("data-latency-preset") === state.preset;
            btn.classList.toggle("active", active);
        }
        var liveBtn = document.getElementById("latencyLiveBtn");
        if (liveBtn) {
            liveBtn.classList.toggle("active-live", state.liveFollow);
            liveBtn.textContent = state.liveFollow ? "● Live (5s)" : "❚❚ Paused (Zoom)";
        }
        var probeBtn = document.getElementById("latencyProbeBtn");
        if (probeBtn) {
            var tripped = !!state.probeOrderTripped;
            probeBtn.classList.toggle("active-probe", state.probeEnabled && !tripped);
            if (tripped) {
                probeBtn.textContent = "Probe TRIPPED (Reset)";
                probeBtn.style.background = "#dc2626";
                probeBtn.style.borderColor = "#ef4444";
                probeBtn.style.color = "#ffffff";
                probeBtn.title = "Order probes halted by fill circuit breaker: " + (state.probeTripReason || "UNEXPECTED_FILL") + " — click to reset";
            } else {
                probeBtn.style.background = "";
                probeBtn.style.borderColor = "";
                probeBtn.style.color = "";
                probeBtn.textContent = state.probeEnabled ? "Probe 10s: ON" : "Probe 10s: OFF";
                probeBtn.title = "Toggle 10s canary probes";
            }
        }
    }

    function pickMetricValue(p) {
        if (state.metricView === "HTTP") {
            return p.httpMs;
        }
        if (state.metricView === "WS") {
            return p.wsMs;
        }
        return p.totMs;
    }

    function buildSeriesDatum(p, yVal) {
        var isLive = p.src === "LIVE_ORDER";
        return {
            value: [p.ts, yVal],
            symbol: isLive ? "diamond" : (p.ok ? "circle" : "triangle"),
            symbolSize: isLive ? 10 : (p.ok ? 4 : 8),
            itemStyle: isLive
                ? { borderColor: "#ffffff", borderWidth: 1.5 }
                : (!p.ok ? { color: "#ef4444" } : undefined),
            rawPoint: p
        };
    }

    function formatTfSplitMeta(catKey, tfSummary, baseMeta) {
        if (state.timeframe !== "ALL" || !tfSummary) {
            return baseMeta;
        }
        var s5 = (tfSummary["5m"] && tfSummary["5m"][catKey]) || {};
        var s15 = (tfSummary["15m"] && tfSummary["15m"][catKey]) || {};
        if ((s5.count || 0) === 0 && (s15.count || 0) === 0) {
            return baseMeta;
        }
        return "5m p50 " + fmtMs(s5.p50Ms) + " (n=" + (s5.count || 0) + ") | 15m p50 " + fmtMs(s15.p50Ms) + " (n=" + (s15.count || 0) + ")";
    }

    function formatWsTfSplitMeta(tfSummary) {
        if (state.timeframe !== "ALL" || !tfSummary) {
            return "HTTP send → /ws/user frame";
        }
        var s5 = (tfSummary["5m"] && tfSummary["5m"].MAKER_PLACE) || {};
        var s15 = (tfSummary["15m"] && tfSummary["15m"].MAKER_PLACE) || {};
        if (s5.avgWsAckMs == null && s15.avgWsAckMs == null) {
            return "HTTP send → /ws/user frame";
        }
        return "Place avg: 5m " + fmtMs(s5.avgWsAckMs) + " | 15m " + fmtMs(s15.avgWsAckMs);
    }

    function renderKpis(data) {
        var strip = document.getElementById("latencyKpiStrip");
        if (!strip || !data || !data.summary) {
            return;
        }
        var s = data.summary;
        var tfSummary = data.timeframeSummary || null;
        var mp = s.MAKER_PLACE || {};
        var mc = s.MAKER_CANCEL || {};
        var tk = s.TAKER_ORDER || {};
        var hb = s.BASELINE_HEARTBEAT || {};
        var tm = s.BASELINE_TIME || {};

        var cards = [
            {
                label: "Maker Place",
                color: SERIES_CONFIG.MAKER_PLACE.color,
                stat: mp,
                val: fmtMs(mp.lastMs),
                sub: "p50 " + fmtMs(mp.p50Ms) + " | p95 " + fmtMs(mp.p95Ms) + " | max " + fmtMs(mp.maxMs),
                meta: formatTfSplitMeta("MAKER_PLACE", tfSummary, "n=" + (mp.count || 0) + " (P:" + (mp.probeCount || 0) + " / L:" + (mp.liveCount || 0) + ")")
            },
            {
                label: "Maker Cancel",
                color: SERIES_CONFIG.MAKER_CANCEL.color,
                stat: mc,
                val: fmtMs(mc.lastMs),
                sub: "p50 " + fmtMs(mc.p50Ms) + " | p95 " + fmtMs(mc.p95Ms) + " | max " + fmtMs(mc.maxMs),
                meta: formatTfSplitMeta("MAKER_CANCEL", tfSummary, "n=" + (mc.count || 0) + " (P:" + (mc.probeCount || 0) + " / L:" + (mc.liveCount || 0) + ")")
            },
            {
                label: "Taker (FOK/FAK)",
                color: SERIES_CONFIG.TAKER_ORDER.color,
                stat: tk,
                val: fmtMs(tk.lastMs),
                sub: "p50 " + fmtMs(tk.p50Ms) + " | p95 " + fmtMs(tk.p95Ms) + " | max " + fmtMs(tk.maxMs),
                meta: formatTfSplitMeta("TAKER_ORDER", tfSummary, "n=" + (tk.count || 0) + " (P:" + (tk.probeCount || 0) + " / L:" + (tk.liveCount || 0) + ")")
            },
            {
                label: "App Sign (EIP-712)",
                color: "#22d3ee",
                val: "avg " + fmtMs(mp.avgAppSignMs),
                sub: "Maker p95: " + fmtMs(mp.p95AppSignMs) + " | Taker p95: " + fmtMs(tk.p95AppSignMs),
                meta: "JVM signing + hash overhead"
            },
            {
                label: "/ws/user Ack (External)",
                color: SERIES_CONFIG.WS_ACK_MAKER.color,
                val: "avg " + fmtMs(mp.avgWsAckMs),
                sub: "Place p95: " + fmtMs(mp.p95WsAckMs) + " | Cancel p95: " + fmtMs(mc.p95WsAckMs),
                meta: formatWsTfSplitMeta(tfSummary)
            },
            {
                label: "Baseline (Edge / L2)",
                color: SERIES_CONFIG.BASELINE_HEARTBEAT.color,
                val: fmtMs(hb.lastMs) + " / " + fmtMs(tm.lastMs),
                sub: "HB p95: " + fmtMs(hb.p95Ms) + " | /time p95: " + fmtMs(tm.p95Ms),
                meta: "No matching engine"
            }
        ];

        var html = "";
        for (var i = 0; i < cards.length; i++) {
            var c = cards[i];
            html += '<div class="stat-box latency-kpi-card" style="border-top: 2px solid ' + c.color + ';">'
                + '<div class="stat-label">' + escapeHtml(c.label) + '</div>'
                + '<div class="stat-val" style="font-size:17px;">' + escapeHtml(c.val) + '</div>'
                + '<div class="stat-sub">' + escapeHtml(c.sub) + '</div>'
                + '<div class="stat-sub" style="font-size:11px;opacity:0.8;">' + escapeHtml(c.meta) + '</div>'
                + '</div>';
        }
        strip.innerHTML = html;

        var metaEl = document.getElementById("latencyMetaInfo");
        if (metaEl) {
            var spanSec = Math.max(1, Math.round((data.toMs - data.fromMs) / 1000));
            metaEl.textContent = "Window: " + fmtTime(data.fromMs) + " – " + fmtTime(data.toMs)
                + " (" + spanSec + "s) | Market: " + state.timeframe
                + " | Today retained: " + data.totalSamplesToday
                + (data.bucketSec > 0 ? (" | Bucket: " + data.bucketSec + "s " + data.stat) : " | Raw");
        }
    }

    function formatTooltip(params) {
        if (!params || params.length === 0) {
            return "";
        }
        var ts = params[0].value[0];
        var lines = ["<div style='font-weight:700;margin-bottom:4px;'>" + fmtTime(ts) + "</div>"];
        for (var i = 0; i < params.length; i++) {
            var item = params[i];
            var p = item.data && item.data.rawPoint;
            if (!p) {
                continue;
            }
            var tfTag = p.tf
                ? (" <span style='color:#60a5fa;font-weight:700;'>[" + escapeHtml(p.tf) + "]</span>")
                : "";
            var srcTag = p.src === "LIVE_ORDER"
                ? "<span style='color:#f87171;font-weight:700;'>[LIVE " + escapeHtml(p.inst || "") + "]</span>"
                : (p.src === "COMBINED" ? "[PROBE+LIVE x" + p.cnt + "]" : "[PROBE" + (p.cnt > 1 ? (" x" + p.cnt) : "") + "]");
            var tauStr = p.tauMs >= 0 ? (" | tau=" + Math.round(p.tauMs / 1000) + "s") : "";
            lines.push(
                "<div style='margin:2px 0;'>"
                + item.marker + " <strong>" + escapeHtml(item.seriesName) + "</strong>" + tfTag + " " + srcTag
                + "<div style='padding-left:14px;font-size:11px;color:#cbd5e1;'>"
                + "Total: <b>" + fmtMs(p.totMs) + "</b>"
                + " | HTTP: " + fmtMs(p.httpMs)
                + " | Sign: " + fmtMs(p.appMs)
                + (p.wsMs !== null && p.wsMs !== undefined ? (" | WS Ack: " + fmtMs(p.wsMs)) : "")
                + tauStr
                + (p.out ? (" | " + escapeHtml(p.out)) : "")
                + "</div></div>"
            );
        }
        return lines.join("");
    }

    function renderCharts(data) {
        if (!window.echarts) {
            return;
        }
        var mainEl = document.getElementById("orderLatencyMainChart");
        var appEl = document.getElementById("orderLatencyAppChart");
        if (!mainEl || !appEl) {
            return;
        }
        if (!state.mainChart) {
            state.mainChart = window.echarts.init(mainEl, null, { renderer: "canvas" });
            state.appChart = window.echarts.init(appEl, null, { renderer: "canvas" });
            window.echarts.connect([state.mainChart, state.appChart]);

            state.mainChart.on("legendselectchanged", function (evt) {
                if (evt && evt.selected) {
                    var names = Object.keys(evt.selected);
                    for (var k = 0; k < names.length; k++) {
                        state.legendSelected[names[k]] = evt.selected[names[k]];
                    }
                }
            });

            state.mainChart.on("datazoom", function (evt) {
                if (state.suppressZoomEvent) {
                    return;
                }
                handleUserZoom(evt);
            });
            window.addEventListener("resize", function () {
                if (state.mainChart) state.mainChart.resize();
                if (state.appChart) state.appChart.resize();
            });
        }

        var points = (data && data.points) ? data.points : [];
        var compareTimeframes = state.timeframe === "ALL";
        var bySeriesKey = {
            MAKER_PLACE: [],
            MAKER_PLACE_5m: [],
            MAKER_PLACE_15m: [],
            MAKER_CANCEL: [],
            MAKER_CANCEL_5m: [],
            MAKER_CANCEL_15m: [],
            TAKER_ORDER: [],
            TAKER_ORDER_5m: [],
            TAKER_ORDER_15m: [],
            BASELINE_HEARTBEAT: [],
            BASELINE_TIME: [],
            WS_ACK_MAKER: [],
            WS_ACK_MAKER_5m: [],
            WS_ACK_MAKER_15m: [],
            WS_ACK_CANCEL: [],
            WS_ACK_CANCEL_5m: [],
            WS_ACK_CANCEL_15m: []
        };
        var appByCat = {
            MAKER_PLACE: [],
            TAKER_ORDER: [],
            BASELINE_HEARTBEAT: []
        };

        for (var i = 0; i < points.length; i++) {
            var p = points[i];
            var tfSuffix = (p.tf === "5m" || p.tf === "15m") ? ("_" + p.tf) : "";
            if (state.metricView === "WS") {
                if (p.cat === "MAKER_PLACE" && p.wsMs !== null && p.wsMs !== undefined) {
                    pushBucketDatum(bySeriesKey, "WS_ACK_MAKER", tfSuffix, compareTimeframes, buildSeriesDatum(p, p.wsMs));
                } else if (p.cat === "MAKER_CANCEL" && p.wsMs !== null && p.wsMs !== undefined) {
                    pushBucketDatum(bySeriesKey, "WS_ACK_CANCEL", tfSuffix, compareTimeframes, buildSeriesDatum(p, p.wsMs));
                } else if (p.cat === "TAKER_ORDER" && p.wsMs !== null && p.wsMs !== undefined) {
                    pushBucketDatum(bySeriesKey, "TAKER_ORDER", tfSuffix, compareTimeframes, buildSeriesDatum(p, p.wsMs));
                }
            } else {
                var val = pickMetricValue(p);
                if (val !== null && val !== undefined) {
                    if (p.cat === "BASELINE_HEARTBEAT" || p.cat === "BASELINE_TIME") {
                        bySeriesKey[p.cat].push(buildSeriesDatum(p, val));
                    } else if (bySeriesKey[p.cat]) {
                        pushBucketDatum(bySeriesKey, p.cat, tfSuffix, compareTimeframes, buildSeriesDatum(p, val));
                    }
                }
                if (p.cat === "MAKER_PLACE" && p.wsMs !== null && p.wsMs !== undefined) {
                    pushBucketDatum(bySeriesKey, "WS_ACK_MAKER", tfSuffix, compareTimeframes, buildSeriesDatum(p, p.wsMs));
                }
            }
            if (appByCat[p.cat]) {
                appByCat[p.cat].push(buildSeriesDatum(p, p.appMs));
            }
        }

        var mainSeries;
        if (compareTimeframes) {
            if (state.metricView === "WS") {
                mainSeries = [
                    makeTimeframeLineSeries("WS_ACK_MAKER", "5m", false, bySeriesKey.WS_ACK_MAKER_5m),
                    makeTimeframeLineSeries("WS_ACK_MAKER", "15m", true, bySeriesKey.WS_ACK_MAKER_15m),
                    makeTimeframeLineSeries("WS_ACK_CANCEL", "5m", false, bySeriesKey.WS_ACK_CANCEL_5m),
                    makeTimeframeLineSeries("WS_ACK_CANCEL", "15m", true, bySeriesKey.WS_ACK_CANCEL_15m),
                    makeTimeframeLineSeries("TAKER_ORDER", "5m", false, bySeriesKey.TAKER_ORDER_5m),
                    makeTimeframeLineSeries("TAKER_ORDER", "15m", true, bySeriesKey.TAKER_ORDER_15m)
                ];
            } else {
                mainSeries = [
                    makeTimeframeLineSeries("MAKER_PLACE", "5m", false, bySeriesKey.MAKER_PLACE_5m),
                    makeTimeframeLineSeries("MAKER_PLACE", "15m", true, bySeriesKey.MAKER_PLACE_15m),
                    makeTimeframeLineSeries("MAKER_CANCEL", "5m", false, bySeriesKey.MAKER_CANCEL_5m),
                    makeTimeframeLineSeries("MAKER_CANCEL", "15m", true, bySeriesKey.MAKER_CANCEL_15m),
                    makeTimeframeLineSeries("TAKER_ORDER", "5m", false, bySeriesKey.TAKER_ORDER_5m),
                    makeTimeframeLineSeries("TAKER_ORDER", "15m", true, bySeriesKey.TAKER_ORDER_15m),
                    makeLineSeries("BASELINE_HEARTBEAT", bySeriesKey.BASELINE_HEARTBEAT, false),
                    makeLineSeries("BASELINE_TIME", bySeriesKey.BASELINE_TIME, false),
                    makeTimeframeLineSeries("WS_ACK_MAKER", "5m", true, bySeriesKey.WS_ACK_MAKER_5m),
                    makeTimeframeLineSeries("WS_ACK_MAKER", "15m", true, bySeriesKey.WS_ACK_MAKER_15m)
                ];
            }
        } else if (state.metricView === "WS") {
            mainSeries = [
                makeLineSeries("WS_ACK_MAKER", bySeriesKey.WS_ACK_MAKER, false),
                makeLineSeries("WS_ACK_CANCEL", bySeriesKey.WS_ACK_CANCEL, false),
                makeLineSeries("TAKER_ORDER", bySeriesKey.TAKER_ORDER, false)
            ];
        } else {
            mainSeries = [
                makeLineSeries("MAKER_PLACE", bySeriesKey.MAKER_PLACE, false),
                makeLineSeries("MAKER_CANCEL", bySeriesKey.MAKER_CANCEL, false),
                makeLineSeries("TAKER_ORDER", bySeriesKey.TAKER_ORDER, false),
                makeLineSeries("BASELINE_HEARTBEAT", bySeriesKey.BASELINE_HEARTBEAT, false),
                makeLineSeries("BASELINE_TIME", bySeriesKey.BASELINE_TIME, false),
                makeLineSeries("WS_ACK_MAKER", bySeriesKey.WS_ACK_MAKER, true)
            ];
        }

        state.suppressZoomEvent = true;
        try {
            state.mainChart.setOption({
                backgroundColor: "transparent",
                animation: false,
                tooltip: {
                    trigger: "axis",
                    axisPointer: { type: "cross", lineStyle: { color: "#475569" } },
                    backgroundColor: "rgba(15, 23, 42, 0.95)",
                    borderColor: "#334155",
                    textStyle: { color: "#f8fafc", fontSize: 12 },
                    formatter: formatTooltip
                },
                legend: {
                    type: "scroll",
                    top: 2,
                    left: 8,
                    right: 96,
                    textStyle: { color: "#94a3b8", fontSize: 11 },
                    pageIconColor: "#94a3b8",
                    pageIconInactiveColor: "#334155",
                    pageTextStyle: { color: "#94a3b8", fontSize: 10 },
                    itemWidth: 14,
                    itemHeight: 8,
                    selected: buildLegendSelected(mainSeries)
                },
                toolbox: {
                    right: 12,
                    top: 0,
                    feature: {
                        dataZoom: { yAxisIndex: "none", title: { zoom: "Drag Zoom", back: "Undo Zoom" } }
                    },
                    iconStyle: { borderColor: "#94a3b8" }
                },
                grid: { left: 58, right: 20, top: 52, bottom: 26 },
                xAxis: {
                    type: "time",
                    min: data.fromMs,
                    max: data.toMs,
                    axisLine: { lineStyle: { color: "#334155" } },
                    axisLabel: { color: "#94a3b8", fontSize: 11 },
                    splitLine: { show: true, lineStyle: { color: "rgba(51,65,85,0.35)" } }
                },
                yAxis: {
                    type: "value",
                    name: "ms",
                    nameTextStyle: { color: "#94a3b8", fontSize: 11 },
                    axisLine: { show: false },
                    axisLabel: { color: "#94a3b8", fontSize: 11 },
                    splitLine: { lineStyle: { color: "rgba(51,65,85,0.4)" } }
                },
                dataZoom: [
                    { type: "inside", xAxisIndex: 0, filterMode: "none" }
                ],
                series: mainSeries
            }, true);

            state.appChart.setOption({
                backgroundColor: "transparent",
                animation: false,
                tooltip: {
                    trigger: "axis",
                    axisPointer: { type: "cross", lineStyle: { color: "#475569" } },
                    backgroundColor: "rgba(15, 23, 42, 0.95)",
                    borderColor: "#334155",
                    textStyle: { color: "#f8fafc", fontSize: 12 },
                    formatter: formatTooltip
                },
                grid: { left: 58, right: 20, top: 28, bottom: 44 },
                xAxis: {
                    type: "time",
                    min: data.fromMs,
                    max: data.toMs,
                    axisLine: { lineStyle: { color: "#334155" } },
                    axisLabel: { color: "#94a3b8", fontSize: 11 },
                    splitLine: { show: true, lineStyle: { color: "rgba(51,65,85,0.35)" } }
                },
                yAxis: {
                    type: "value",
                    name: "Sign ms",
                    nameTextStyle: { color: "#94a3b8", fontSize: 11 },
                    axisLine: { show: false },
                    axisLabel: { color: "#94a3b8", fontSize: 11 },
                    splitLine: { lineStyle: { color: "rgba(51,65,85,0.4)" } }
                },
                dataZoom: [
                    { type: "inside", xAxisIndex: 0, filterMode: "none" },
                    {
                        type: "slider",
                        xAxisIndex: 0,
                        height: 18,
                        bottom: 6,
                        borderColor: "#334155",
                        fillerColor: "rgba(59,130,246,0.18)",
                        handleStyle: { color: "#3b82f6" },
                        textStyle: { color: "#94a3b8", fontSize: 10 }
                    }
                ],
                series: [
                    {
                        name: "App Sign: Maker",
                        type: "line",
                        showSymbol: true,
                        smooth: false,
                        lineStyle: { width: 1.6, color: "#22d3ee" },
                        itemStyle: { color: "#22d3ee" },
                        data: appByCat.MAKER_PLACE
                    },
                    {
                        name: "App Sign: Taker",
                        type: "line",
                        showSymbol: true,
                        smooth: false,
                        lineStyle: { width: 1.4, color: "#c084fc" },
                        itemStyle: { color: "#c084fc" },
                        data: appByCat.TAKER_ORDER
                    },
                    {
                        name: "App Sign: Heartbeat HMAC",
                        type: "line",
                        showSymbol: false,
                        smooth: false,
                        lineStyle: { width: 1.2, type: "dashed", color: "#34d399" },
                        itemStyle: { color: "#34d399" },
                        data: appByCat.BASELINE_HEARTBEAT
                    }
                ]
            }, true);

            state.mainChart.dispatchAction({
                type: "takeGlobalCursor",
                key: "dataZoomSelect",
                dataZoomSelectActive: true
            });
        } finally {
            setTimeout(function () {
                state.suppressZoomEvent = false;
            }, 40);
        }
    }

    function pushBucketDatum(bySeriesKey, baseKey, tfSuffix, compareTimeframes, datum) {
        if (compareTimeframes) {
            var targetKey = tfSuffix ? (baseKey + tfSuffix) : (baseKey + "_5m");
            if (bySeriesKey[targetKey]) {
                bySeriesKey[targetKey].push(datum);
            }
            return;
        }
        if (bySeriesKey[baseKey]) {
            bySeriesKey[baseKey].push(datum);
        }
    }

    function buildLegendSelected(seriesList) {
        var selected = {};
        for (var i = 0; i < seriesList.length; i++) {
            var name = seriesList[i].name;
            selected[name] = state.legendSelected[name] !== false;
        }
        return selected;
    }

    function makeLineSeries(key, dataArr, dashed) {
        var cfg = SERIES_CONFIG[key] || { label: key, color: "#cbd5e1" };
        return buildStyledSeries(cfg.label, cfg.color, dataArr, dashed);
    }

    function makeTimeframeLineSeries(key, tfLabel, dashed, dataArr) {
        var cfg = SERIES_CONFIG[key] || { label: key, color: "#cbd5e1" };
        var color = (tfLabel === "15m" && cfg.color15m) ? cfg.color15m : cfg.color;
        return buildStyledSeries(cfg.label + " (" + tfLabel + ")", color, dataArr, dashed);
    }

    function buildStyledSeries(name, color, dataArr, dashed) {
        return {
            name: name,
            type: "line",
            showSymbol: true,
            smooth: false,
            connectNulls: false,
            lineStyle: {
                width: dashed ? 1.5 : 1.8,
                type: dashed ? "dashed" : "solid",
                color: color
            },
            itemStyle: { color: color },
            data: dataArr
        };
    }

    function handleUserZoom(evt) {
        if (!state.mainChart) {
            return;
        }
        var startVal = null;
        var endVal = null;
        if (evt && evt.batch && evt.batch.length > 0) {
            startVal = evt.batch[0].startValue;
            endVal = evt.batch[0].endValue;
        }
        if (startVal === undefined || startVal === null || endVal === undefined || endVal === null) {
            var opt = state.mainChart.getOption();
            if (opt && opt.dataZoom && opt.dataZoom[0]) {
                var dz = opt.dataZoom[0];
                if (typeof dz.startValue === "number" && typeof dz.endValue === "number") {
                    startVal = dz.startValue;
                    endVal = dz.endValue;
                } else if (typeof dz.start === "number" && typeof dz.end === "number" && opt.xAxis && opt.xAxis[0]) {
                    var minX = opt.xAxis[0].min;
                    var maxX = opt.xAxis[0].max;
                    if (typeof minX === "number" && typeof maxX === "number") {
                        startVal = minX + (dz.start / 100) * (maxX - minX);
                        endVal = minX + (dz.end / 100) * (maxX - minX);
                    }
                }
            }
        }
        if (typeof startVal === "number" && typeof endVal === "number" && endVal > startVal + 1000) {
            state.liveFollow = false;
            state.customFromMs = Math.round(startVal);
            state.customToMs = Math.round(endVal);
            updateToolbarUi();
            if (state.zoomDebounceTimer) {
                clearTimeout(state.zoomDebounceTimer);
            }
            state.zoomDebounceTimer = setTimeout(function () {
                refreshLatencyData();
            }, 150);
        }
    }

    async function refreshLatencyData() {
        if (state.isFetching) {
            return;
        }
        state.isFetching = true;
        try {
            var bounds = computeWindowBounds();
            var spanMs = Math.max(1000, bounds.toMs - bounds.fromMs);
            var bucketSec = defaultBucketForSpan(spanMs, state.stat);
            var url = "/api/telemetry/order-latency?fromMs=" + bounds.fromMs
                + "&toMs=" + bounds.toMs
                + "&source=" + encodeURIComponent(state.source)
                + "&timeframe=" + encodeURIComponent(state.timeframe)
                + "&stat=" + encodeURIComponent(state.stat)
                + "&bucketSec=" + bucketSec;
            var res = await fetch(url);
            if (!res.ok) {
                return;
            }
            var data = await res.json();
            state.probeEnabled = !!data.probeEnabled;
            state.probeOrderTripped = !!data.probeOrderTripped;
            state.probeTripReason = data.probeTripReason || "";
            updateToolbarUi();
            renderKpis(data);
            renderCharts(data);
        } catch (ignored) {
            // Best-effort dashboard poll; next tick retries cleanly
        } finally {
            state.isFetching = false;
        }
    }

    function bindControls() {
        var presetButtons = document.querySelectorAll("[data-latency-preset]");
        for (var i = 0; i < presetButtons.length; i++) {
            presetButtons[i].addEventListener("click", function () {
                state.preset = this.getAttribute("data-latency-preset");
                state.liveFollow = true;
                state.customFromMs = null;
                state.customToMs = null;
                updateToolbarUi();
                refreshLatencyData();
            });
        }

        var statSelect = document.getElementById("latencyStatSelect");
        if (statSelect) {
            statSelect.addEventListener("change", function () {
                state.stat = this.value;
                refreshLatencyData();
            });
        }

        var sourceSelect = document.getElementById("latencySourceSelect");
        if (sourceSelect) {
            sourceSelect.addEventListener("change", function () {
                state.source = this.value;
                refreshLatencyData();
            });
        }

        var timeframeSelect = document.getElementById("latencyTimeframeSelect");
        if (timeframeSelect) {
            timeframeSelect.addEventListener("change", function () {
                state.timeframe = this.value;
                refreshLatencyData();
            });
        }

        var metricSelect = document.getElementById("latencyMetricSelect");
        if (metricSelect) {
            metricSelect.addEventListener("change", function () {
                state.metricView = this.value;
                refreshLatencyData();
            });
        }

        var liveBtn = document.getElementById("latencyLiveBtn");
        if (liveBtn) {
            liveBtn.addEventListener("click", function () {
                state.liveFollow = true;
                state.customFromMs = null;
                state.customToMs = null;
                updateToolbarUi();
                refreshLatencyData();
            });
        }

        var resetBtn = document.getElementById("latencyResetZoomBtn");
        if (resetBtn) {
            resetBtn.addEventListener("click", function () {
                state.liveFollow = true;
                state.customFromMs = null;
                state.customToMs = null;
                updateToolbarUi();
                refreshLatencyData();
            });
        }

        var probeBtn = document.getElementById("latencyProbeBtn");
        if (probeBtn) {
            probeBtn.addEventListener("click", async function () {
                try {
                    var target = state.probeOrderTripped ? true : !state.probeEnabled;
                    var res = await fetch("/api/telemetry/order-latency/probe?enabled=" + target, { method: "POST" });
                    if (res.ok) {
                        var payload = await res.json();
                        state.probeEnabled = !!payload.enabled;
                        state.probeOrderTripped = !!payload.orderTripped;
                        state.probeTripReason = payload.tripReason || "";
                        updateToolbarUi();
                    }
                } catch (ignored) {
                    // Ignore transient network errors
                }
            });
        }
    }

    window.addEventListener("DOMContentLoaded", function () {
        if (!document.getElementById("orderLatencyMainChart")) {
            return;
        }
        bindControls();
        updateToolbarUi();
        refreshLatencyData();
        state.pollTimer = setInterval(function () {
            if (state.liveFollow) {
                refreshLatencyData();
            }
        }, 5000);
    });
})();
