import { submitBacktest } from "./api.js?v=20261219";

export class RunnerModalController {
    constructor(onSubmitted) {
        this.onSubmitted = onSubmitted;
        this.metadata = null;
        this.strategyByName = new Map();
        this.datasetByKey = new Map();
        this.currentStrategyParams = {};
        this.selectedTimeframe = "15m";
        this.maxTauManuallyEdited = false;

        this.dialog = document.getElementById("runner-dialog");
        this.form = document.getElementById("runner-form");
        this.titleEl = document.getElementById("runner-title");
        this.errorEl = document.getElementById("runner-error");
        this.strategySelect = document.getElementById("run-strategy");
        this.labelInput = document.getElementById("run-label");
        this.symbolSelect = document.getElementById("run-symbol");
        this.timeframeSelect = document.getElementById("run-timeframe");
        this.datasetHint = document.getElementById("run-dataset-hint");
        this.startDateInput = document.getElementById("run-start-date");
        this.endDateInput = document.getElementById("run-end-date");
        this.fullRangeCheckbox = document.getElementById("run-full-range");
        this.forceNewCheckbox = document.getElementById("run-force-new");
        this.overwriteDaysCheckbox = document.getElementById("run-overwrite-days");
        this.capitalInput = document.getElementById("run-capital");
        this.takerClobLatencyInput = document.getElementById("run-taker-clob-latency");
        this.makerClobLatencyInput = document.getElementById("run-maker-clob-latency");
        this.userWsLatencyInput = document.getElementById("run-user-ws-latency");
        this.clobLatencyModeSelect = document.getElementById("run-clob-latency-mode");
        this.clobLatencyPresetSelect = document.getElementById("run-clob-latency-preset");
        this.clobLatencyPresetField = document.getElementById("clob-latency-preset-field");
        this.heuristicParamsDetails = document.getElementById("heuristic-params-details");
        this.hlSeedInput = document.getElementById("run-hl-seed");
        this.hlCongProbInput = document.getElementById("run-hl-cong-prob");
        this.hlStayProbInput = document.getElementById("run-hl-stay-prob");
        this.hlCalmMakerInput = document.getElementById("run-hl-calm-maker");
        this.hlCongMakerInput = document.getElementById("run-hl-cong-maker");
        this.hlMaxMakerInput = document.getElementById("run-hl-max-maker");
        this.hlCongWsInput = document.getElementById("run-hl-cong-ws");
        this.hlMaxWsInput = document.getElementById("run-hl-max-ws");
        this.hlTakerScaleInput = document.getElementById("run-hl-taker-scale");
        this.makerFeeRateInput = document.getElementById("run-maker-fee-rate");
        this.binanceDelayInput = document.getElementById("run-binance-delay");
        this.krakenDelayInput = document.getElementById("run-kraken-delay");
        this.coinbaseDelayInput = document.getElementById("run-coinbase-delay");
        this.keyParamsGrid = document.getElementById("key-params-grid");
        this.rawJsonTextarea = document.getElementById("run-params-json");
        this.jsonParseErrorEl = document.getElementById("json-parse-error");
        this.submitBtn = document.getElementById("btn-runner-submit");

        this.bindEvents();
    }

    bindEvents() {
        document.getElementById("btn-runner-close").addEventListener("click", () => this.dialog.close());
        document.getElementById("btn-runner-cancel").addEventListener("click", () => this.dialog.close());
        this.dialog.addEventListener("close", () => {
            this.dialog.returnValue = "";
        });

        this.strategySelect.addEventListener("change", () => {
            const meta = this.strategyByName.get(this.strategySelect.value);
            const defaultTf = meta?.timeframe || "15m";
            if ([...this.timeframeSelect.options].some((o) => o.value === defaultTf)) {
                this.timeframeSelect.value = defaultTf;
                this.selectedTimeframe = defaultTf;
                this.updateDatasetHintAndDates(this.fullRangeCheckbox.checked);
                this.syncDateInputsEnabled();
            }
            this.resetParamsToStrategyDefaults(this.strategySelect.value);
        });

        this.symbolSelect.addEventListener("change", () => {
            this.updateDatasetHintAndDates(this.fullRangeCheckbox.checked);
            this.syncDateInputsEnabled();
        });

        this.timeframeSelect.addEventListener("change", () => {
            this.applyTimeframeChange(this.timeframeSelect.value);
        });

        this.fullRangeCheckbox.addEventListener("change", () => {
            this.syncDateInputsEnabled();
        });

        this.forceNewCheckbox.addEventListener("change", () => {
            this.syncMergeOptionsEnabled();
        });

        this.clobLatencyModeSelect.addEventListener("change", () => {
            this.syncLatencyModelUi();
        });

        this.clobLatencyPresetSelect.addEventListener("change", () => {
            const preset = this.clobLatencyPresetSelect.value;
            if (preset !== "CUSTOM") {
                this.applyHeuristicPresetValues(preset);
            } else {
                this.heuristicParamsDetails.open = true;
            }
            this.syncLatencyModelUi();
        });

        for (const el of [
            this.hlCongProbInput, this.hlStayProbInput, this.hlCalmMakerInput,
            this.hlCongMakerInput, this.hlMaxMakerInput, this.hlCongWsInput,
            this.hlMaxWsInput, this.hlTakerScaleInput
        ]) {
            el.addEventListener("input", () => {
                if (this.clobLatencyPresetSelect.value !== "CUSTOM") {
                    this.clobLatencyPresetSelect.value = "CUSTOM";
                }
            });
        }

        document.getElementById("btn-reset-strategy-params").addEventListener("click", () => {
            this.resetParamsToStrategyDefaults(this.strategySelect.value);
        });

        this.rawJsonTextarea.addEventListener("input", () => {
            this.syncFromRawJson();
        });

        this.form.addEventListener("submit", async (e) => {
            e.preventDefault();
            await this.handleSubmit();
        });
    }

    setMetadata(metadata) {
        this.metadata = metadata;
        this.strategyByName.clear();
        this.datasetByKey.clear();

        this.strategySelect.innerHTML = "";
        for (const s of (metadata.strategies || [])) {
            this.strategyByName.set(s.name, s);
            const opt = document.createElement("option");
            opt.value = s.name;
            opt.textContent = s.name;
            this.strategySelect.appendChild(opt);
        }

        const timeframes = Array.isArray(metadata.timeframes) && metadata.timeframes.length > 0
            ? metadata.timeframes
            : ["15m", "5m"];
        this.timeframeSelect.innerHTML = "";
        for (const tf of timeframes) {
            const opt = document.createElement("option");
            opt.value = tf;
            opt.textContent = tf;
            this.timeframeSelect.appendChild(opt);
        }

        const symbols = [];
        for (const ds of (metadata.datasets || [])) {
            const tf = ds.timeframe || "15m";
            this.datasetByKey.set(`${ds.symbol}|${tf}`, ds);
            if (!symbols.includes(ds.symbol)) {
                symbols.push(ds.symbol);
            }
        }
        if (!symbols.includes(metadata.defaultSymbol || "BTCUSDT")) {
            symbols.unshift(metadata.defaultSymbol || "BTCUSDT");
        }
        this.symbolSelect.innerHTML = "";
        for (const sym of symbols) {
            const opt = document.createElement("option");
            opt.value = sym;
            opt.textContent = sym;
            this.symbolSelect.appendChild(opt);
        }
    }

    openForNew() {
        if (!this.metadata) return;
        this.hideError();
        this.titleEl.textContent = "Spustit nový backtest";
        this.labelInput.value = "";

        this.strategySelect.value = this.metadata.defaultStrategy || this.strategySelect.options[0]?.value || "";
        this.symbolSelect.value = this.metadata.defaultSymbol || this.symbolSelect.options[0]?.value || "BTCUSDT";
        const defaultTf = this.strategyByName.get(this.strategySelect.value)?.timeframe || "15m";
        this.timeframeSelect.value = [...this.timeframeSelect.options].some((o) => o.value === defaultTf)
            ? defaultTf
            : (this.timeframeSelect.options[0]?.value || "15m");
        this.selectedTimeframe = this.timeframeSelect.value || "15m";
        this.maxTauManuallyEdited = false;

        this.capitalInput.value = String(this.metadata.defaultInitialCapital ?? 10000);
        this.takerClobLatencyInput.value = String(this.metadata.defaultTakerClobLatencyMs ?? 100);
        this.makerClobLatencyInput.value = String(this.metadata.defaultMakerClobLatencyMs ?? 25);
        this.userWsLatencyInput.value = String(this.metadata.defaultUserWsLatencyMs ?? 0);
        this.clobLatencyModeSelect.value = this.metadata.defaultClobLatencyMode || "REPLAY_WITH_HEURISTIC_FALLBACK";
        this.clobLatencyPresetSelect.value = this.metadata.defaultClobLatencyPreset || "EMPIRICAL";
        this.applyHeuristicPresetValues(this.clobLatencyPresetSelect.value);
        this.heuristicParamsDetails.open = false;
        this.syncLatencyModelUi();
        this.makerFeeRateInput.value = String(this.metadata.defaultMakerFeeRate ?? 0.0);
        const delays = this.metadata.defaultExchangeDelays || {};
        this.binanceDelayInput.value = String(delays.binanceDelayMs ?? 106);
        this.krakenDelayInput.value = String(delays.krakenDelayMs ?? 14);
        this.coinbaseDelayInput.value = String(delays.coinbaseDelayMs ?? 53);

        this.fullRangeCheckbox.checked = this.hasDataset(this.symbolSelect.value, this.selectedTimeframe);
        this.forceNewCheckbox.checked = false;
        this.overwriteDaysCheckbox.checked = false;
        this.syncMergeOptionsEnabled();
        this.updateDatasetHintAndDates(true);
        this.syncDateInputsEnabled();
        this.resetParamsToStrategyDefaults(this.strategySelect.value);

        this.dialog.showModal();
    }

    openForClone(runDetail) {
        if (!this.metadata || !runDetail || !runDetail.config) return;
        this.hideError();
        this.titleEl.textContent = "Klonovat & upravit backtest";
        const cfg = runDetail.config;
        const summary = runDetail.summary;

        this.labelInput.value = summary && summary.label ? `${summary.label} (kopie)` : "";
        if (this.strategyByName.has(cfg.strategyName)) {
            this.strategySelect.value = cfg.strategyName;
        }
        if ([...this.symbolSelect.options].some((o) => o.value === cfg.symbol)) {
            this.symbolSelect.value = cfg.symbol;
        }
        const clonedTf = cfg.timeframe || resolveTimeframeFromParams(cfg.strategyParams) || "15m";
        if ([...this.timeframeSelect.options].some((o) => o.value === clonedTf)) {
            this.timeframeSelect.value = clonedTf;
        }
        this.selectedTimeframe = this.timeframeSelect.value || clonedTf;

        const meta = this.strategyByName.get(this.strategySelect.value);
        const maxTauDesc = meta?.parameters?.find((p) => p.name === "maxTauMs");
        if (maxTauDesc && cfg.strategyParams && Object.prototype.hasOwnProperty.call(cfg.strategyParams, "maxTauMs")) {
            const expectedAuto = adaptMaxTauMs(
                Number(maxTauDesc.defaultValue),
                meta?.timeframe || "15m",
                this.selectedTimeframe
            );
            this.maxTauManuallyEdited = Number(cfg.strategyParams.maxTauMs) !== expectedAuto;
        } else {
            this.maxTauManuallyEdited = false;
        }

        this.fullRangeCheckbox.checked = false;
        this.forceNewCheckbox.checked = false;
        this.overwriteDaysCheckbox.checked = false;
        this.syncMergeOptionsEnabled();
        this.startDateInput.value = cfg.startDate || "";
        this.endDateInput.value = cfg.endDate || "";
        this.syncDateInputsEnabled();
        this.updateDatasetHintAndDates(false);

        this.capitalInput.value = String(cfg.initialCapital ?? 10000);
        this.takerClobLatencyInput.value = String(cfg.takerClobLatencyMs ?? 100);
        this.makerClobLatencyInput.value = String(cfg.makerClobLatencyMs ?? 25);
        this.userWsLatencyInput.value = String(cfg.userWsLatencyMs ?? 0);
        this.clobLatencyModeSelect.value = cfg.clobLatencyMode || "STATIC";
        this.clobLatencyPresetSelect.value = cfg.clobLatencyPreset || "EMPIRICAL";
        if (cfg.clobLatencyParams && Object.keys(cfg.clobLatencyParams).length > 0) {
            this.setHeuristicParamInputs(cfg.clobLatencyParams);
        } else {
            this.applyHeuristicPresetValues(this.clobLatencyPresetSelect.value);
        }
        this.heuristicParamsDetails.open = this.clobLatencyPresetSelect.value === "CUSTOM";
        this.syncLatencyModelUi();
        this.makerFeeRateInput.value = String(cfg.makerFeeRate ?? 0.0);
        this.binanceDelayInput.value = String(cfg.binanceDelayMs ?? 106);
        this.krakenDelayInput.value = String(cfg.krakenDelayMs ?? 14);
        this.coinbaseDelayInput.value = String(cfg.coinbaseDelayMs ?? 53);

        const clonedParams = { ...(cfg.strategyParams || {}) };
        const tfParam = findTimeframeParamName(meta);
        if (tfParam) {
            clonedParams[tfParam] = this.selectedTimeframe;
        }
        this.loadParamsForStrategy(cfg.strategyName, clonedParams);
        this.dialog.showModal();
    }

    hasDataset(symbol, timeframe) {
        return this.datasetByKey.has(`${symbol}|${timeframe}`);
    }

    updateDatasetHintAndDates(fillDatesFromBounds) {
        const ds = this.datasetByKey.get(`${this.symbolSelect.value}|${this.selectedTimeframe}`);
        if (ds) {
            this.datasetHint.textContent = `Dostupná data (${this.selectedTimeframe}): ${ds.minDate} – ${ds.maxDate} (${ds.dayCount} dnů, ${ds.marketCount} trhů)`;
            if (fillDatesFromBounds || !this.startDateInput.value || !this.endDateInput.value) {
                this.startDateInput.value = ds.minDate;
                this.endDateInput.value = ds.maxDate;
            }
        } else {
            this.datasetHint.textContent = `V collector-dir nejsou zjištěny lokální soubory pro ${this.symbolSelect.value} (${this.selectedTimeframe}).`;
            if (fillDatesFromBounds) {
                this.startDateInput.value = this.metadata?.defaultStartDate || "";
                this.endDateInput.value = new Date().toISOString().slice(0, 10);
            }
        }
    }

    syncDateInputsEnabled() {
        const full = this.fullRangeCheckbox.checked;
        this.startDateInput.disabled = full;
        this.endDateInput.disabled = full;
        if (full) {
            const ds = this.datasetByKey.get(`${this.symbolSelect.value}|${this.selectedTimeframe}`);
            if (ds) {
                this.startDateInput.value = ds.minDate;
                this.endDateInput.value = ds.maxDate;
            }
        }
    }

    syncMergeOptionsEnabled() {
        const forceNew = this.forceNewCheckbox.checked;
        if (forceNew) {
            this.overwriteDaysCheckbox.checked = false;
        }
        this.overwriteDaysCheckbox.disabled = forceNew;
    }

    syncLatencyModelUi() {
        const isStatic = this.clobLatencyModeSelect.value === "STATIC";
        this.clobLatencyPresetField.classList.toggle("hidden", isStatic);
        this.heuristicParamsDetails.classList.toggle("hidden", isStatic);
    }

    applyHeuristicPresetValues(presetName) {
        const defaultsMap = this.metadata?.clobLatencyPresetDefaults || {};
        const vals = defaultsMap[presetName] || defaultsMap.EMPIRICAL || {
            seed: 42,
            congestionProbability: 0.15,
            stayCongestedProb: 0.55,
            calmMakerMedianMs: 25,
            congestedMakerMedianMs: 60,
            maxCongestedMakerMs: 250,
            congestedUserWsMedianMs: 160,
            maxCongestedUserWsMs: 1200,
            takerCongestionScale: 1.0
        };
        this.setHeuristicParamInputs(vals);
    }

    setHeuristicParamInputs(vals) {
        this.hlSeedInput.value = String(vals.seed ?? 42);
        this.hlCongProbInput.value = String(vals.congestionProbability ?? 0.15);
        this.hlStayProbInput.value = String(vals.stayCongestedProb ?? 0.55);
        this.hlCalmMakerInput.value = String(vals.calmMakerMedianMs ?? 25);
        this.hlCongMakerInput.value = String(vals.congestedMakerMedianMs ?? 60);
        this.hlMaxMakerInput.value = String(vals.maxCongestedMakerMs ?? 250);
        this.hlCongWsInput.value = String(vals.congestedUserWsMedianMs ?? 160);
        this.hlMaxWsInput.value = String(vals.maxCongestedUserWsMs ?? 1200);
        this.hlTakerScaleInput.value = String(vals.takerCongestionScale ?? 1.0);
    }

    collectHeuristicParamsPayload() {
        if (this.clobLatencyModeSelect.value === "STATIC") {
            return null;
        }
        if (this.clobLatencyPresetSelect.value !== "CUSTOM") {
            return { seed: Number(this.hlSeedInput.value) };
        }
        return {
            seed: Number(this.hlSeedInput.value),
            congestionProbability: Number(this.hlCongProbInput.value),
            stayCongestedProb: Number(this.hlStayProbInput.value),
            calmMakerMedianMs: Number(this.hlCalmMakerInput.value),
            congestedMakerMedianMs: Number(this.hlCongMakerInput.value),
            maxCongestedMakerMs: Number(this.hlMaxMakerInput.value),
            congestedUserWsMedianMs: Number(this.hlCongWsInput.value),
            maxCongestedUserWsMs: Number(this.hlMaxWsInput.value),
            takerCongestionScale: Number(this.hlTakerScaleInput.value)
        };
    }

    applyTimeframeChange(newTimeframe) {
        this.selectedTimeframe = newTimeframe || "15m";
        this.updateDatasetHintAndDates(this.fullRangeCheckbox.checked);
        this.syncDateInputsEnabled();

        const meta = this.strategyByName.get(this.strategySelect.value);
        if (!meta) return;

        const tfParam = findTimeframeParamName(meta);
        if (tfParam) {
            this.currentStrategyParams[tfParam] = this.selectedTimeframe;
        }
        const maxTauDesc = Array.isArray(meta.parameters)
            ? meta.parameters.find((p) => p.name === "maxTauMs")
            : null;
        if (maxTauDesc && !this.maxTauManuallyEdited) {
            this.currentStrategyParams.maxTauMs = adaptMaxTauMs(
                Number(maxTauDesc.defaultValue),
                meta.timeframe || "15m",
                this.selectedTimeframe
            );
        }

        this.renderKeyParams(meta, this.currentStrategyParams);
        this.rawJsonTextarea.value = JSON.stringify(this.currentStrategyParams, null, 2);
        this.jsonParseErrorEl.classList.add("hidden");
        this.jsonParseErrorEl.textContent = "";
    }

    resetParamsToStrategyDefaults(strategyName) {
        this.maxTauManuallyEdited = false;
        const meta = this.strategyByName.get(strategyName);
        const defaults = {};
        if (meta && Array.isArray(meta.parameters)) {
            for (const p of meta.parameters) {
                defaults[p.name] = p.defaultValue;
            }
            const tfParam = findTimeframeParamName(meta);
            if (tfParam) {
                defaults[tfParam] = this.selectedTimeframe;
            }
            const maxTauDesc = meta.parameters.find((p) => p.name === "maxTauMs");
            if (maxTauDesc) {
                defaults.maxTauMs = adaptMaxTauMs(
                    Number(maxTauDesc.defaultValue),
                    meta.timeframe || "15m",
                    this.selectedTimeframe
                );
            }
        }
        this.loadParamsForStrategy(strategyName, defaults);
    }

    loadParamsForStrategy(strategyName, paramValues) {
        const meta = this.strategyByName.get(strategyName);
        const merged = {};
        if (meta && Array.isArray(meta.parameters)) {
            for (const p of meta.parameters) {
                merged[p.name] = Object.prototype.hasOwnProperty.call(paramValues, p.name)
                    ? paramValues[p.name]
                    : p.defaultValue;
            }
        }
        this.currentStrategyParams = merged;
        this.renderKeyParams(meta, merged);
        this.rawJsonTextarea.value = JSON.stringify(merged, null, 2);
        this.jsonParseErrorEl.classList.add("hidden");
        this.jsonParseErrorEl.textContent = "";
    }

    renderKeyParams(meta, values) {
        this.keyParamsGrid.innerHTML = "";
        const params = meta && Array.isArray(meta.parameters) ? meta.parameters.filter((p) => p.keyParam) : [];
        if (params.length === 0) {
            const msg = document.createElement("p");
            msg.className = "field-hint";
            msg.textContent = "Tato strategie neexponuje konfigurovatelné parametry.";
            this.keyParamsGrid.appendChild(msg);
            return;
        }

        for (const p of params) {
            const field = document.createElement("div");
            field.className = "form-field";

            const label = document.createElement("label");
            label.setAttribute("for", `kp-${p.name}`);
            const nameSpan = document.createElement("span");
            nameSpan.textContent = p.name;
            const effectiveDefault = p.name === "maxTauMs"
                ? adaptMaxTauMs(Number(p.defaultValue), meta?.timeframe || "15m", this.selectedTimeframe)
                : p.defaultValue;
            const defSpan = document.createElement("span");
            defSpan.className = "muted";
            defSpan.textContent = (p.name === "maxTauMs" && Number(effectiveDefault) !== Number(p.defaultValue))
                ? `def: ${effectiveDefault} (auto ${this.selectedTimeframe})`
                : `def: ${p.defaultValue}`;
            label.append(nameSpan, defSpan);

            const val = values[p.name];
            let input;
            if (p.type === "boolean") {
                input = document.createElement("select");
                input.className = "select";
                for (const boolVal of ["true", "false"]) {
                    const o = document.createElement("option");
                    o.value = boolVal;
                    o.textContent = boolVal;
                    input.appendChild(o);
                }
                input.value = String(Boolean(val));
            } else {
                input = document.createElement("input");
                input.className = "input";
                input.type = (p.type === "int" || p.type === "long" || p.type === "double") ? "number" : "text";
                if (p.type === "double") {
                    input.step = "any";
                } else if (p.type === "int" || p.type === "long") {
                    input.step = "1";
                }
                input.value = val != null ? String(val) : "";
            }
            input.id = `kp-${p.name}`;
            input.dataset.paramName = p.name;
            input.dataset.paramType = p.type;
            this.updateModifiedClass(input, effectiveDefault, val, p.type);

            input.addEventListener("input", () => {
                const parsed = parseInputValue(input.value, p.type);
                if (parsed !== undefined) {
                    this.currentStrategyParams[p.name] = parsed;
                    if (p.name === "maxTauMs") {
                        this.maxTauManuallyEdited = Number(parsed) !== Number(effectiveDefault);
                    }
                    this.rawJsonTextarea.value = JSON.stringify(this.currentStrategyParams, null, 2);
                    this.jsonParseErrorEl.classList.add("hidden");
                    this.updateModifiedClass(input, effectiveDefault, parsed, p.type);
                }
            });

            field.append(label, input);
            this.keyParamsGrid.appendChild(field);
        }
    }

    syncFromRawJson() {
        try {
            const parsed = JSON.parse(this.rawJsonTextarea.value);
            if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
                throw new Error("Kořenová hodnota musí být JSON objekt s parametry.");
            }
            this.currentStrategyParams = parsed;
            this.jsonParseErrorEl.classList.add("hidden");
            this.jsonParseErrorEl.textContent = "";

            const jsonTf = resolveTimeframeFromParams(parsed);
            if (jsonTf && jsonTf !== this.selectedTimeframe
                    && [...this.timeframeSelect.options].some((o) => o.value === jsonTf)) {
                this.timeframeSelect.value = jsonTf;
                this.selectedTimeframe = jsonTf;
                this.updateDatasetHintAndDates(this.fullRangeCheckbox.checked);
                this.syncDateInputsEnabled();
            }

            const meta = this.strategyByName.get(this.strategySelect.value);
            if (meta) {
                for (const p of meta.parameters.filter((d) => d.keyParam)) {
                    const input = document.getElementById(`kp-${p.name}`);
                    if (input && Object.prototype.hasOwnProperty.call(parsed, p.name)) {
                        input.value = String(parsed[p.name]);
                        const effectiveDefault = p.name === "maxTauMs"
                            ? adaptMaxTauMs(Number(p.defaultValue), meta.timeframe || "15m", this.selectedTimeframe)
                            : p.defaultValue;
                        if (p.name === "maxTauMs") {
                            this.maxTauManuallyEdited = Number(parsed[p.name]) !== Number(effectiveDefault);
                        }
                        this.updateModifiedClass(input, effectiveDefault, parsed[p.name], p.type);
                    }
                }
            }
        } catch (err) {
            this.jsonParseErrorEl.textContent = `Neplatný JSON: ${err.message}`;
            this.jsonParseErrorEl.classList.remove("hidden");
        }
    }

    updateModifiedClass(inputEl, defaultVal, currentVal, type) {
        const same = (type === "double" || type === "int" || type === "long")
            ? Number(defaultVal) === Number(currentVal)
            : String(defaultVal) === String(currentVal);
        inputEl.classList.toggle("param-modified", !same);
    }

    async handleSubmit() {
        this.hideError();
        let parsedJsonParams = this.currentStrategyParams;
        try {
            parsedJsonParams = JSON.parse(this.rawJsonTextarea.value || "{}");
            if (!parsedJsonParams || typeof parsedJsonParams !== "object" || Array.isArray(parsedJsonParams)) {
                throw new Error("Parametry strategie musí být JSON objekt.");
            }
        } catch (err) {
            this.showError(`Neplatný JSON parametrů strategie: ${err.message}`);
            return;
        }

        const meta = this.strategyByName.get(this.strategySelect.value);
        const overrides = {};
        if (meta && Array.isArray(meta.parameters) && meta.parameters.length > 0) {
            const defaultsMap = new Map(meta.parameters.map((p) => [p.name, p]));
            for (const [k, v] of Object.entries(parsedJsonParams)) {
                const desc = defaultsMap.get(k);
                if (!desc) {
                    overrides[k] = v;
                    continue;
                }
                const effectiveDefault = k === "maxTauMs"
                    ? adaptMaxTauMs(Number(desc.defaultValue), meta.timeframe || "15m", this.selectedTimeframe)
                    : desc.defaultValue;
                const same = (desc.type === "double" || desc.type === "int" || desc.type === "long")
                    ? Number(effectiveDefault) === Number(v)
                    : String(effectiveDefault) === String(v);
                if (!same) {
                    overrides[k] = v;
                }
            }
        } else if (Object.keys(parsedJsonParams).length > 0) {
            Object.assign(overrides, parsedJsonParams);
        }

        const fullRange = this.fullRangeCheckbox.checked;
        const payload = {
            label: this.labelInput.value.trim() || null,
            strategyName: this.strategySelect.value,
            symbol: this.symbolSelect.value,
            timeframe: this.selectedTimeframe,
            startDate: fullRange ? null : (this.startDateInput.value || null),
            endDate: fullRange ? null : (this.endDateInput.value || null),
            fullRange,
            initialCapital: Number(this.capitalInput.value),
            takerClobLatencyMs: Number(this.takerClobLatencyInput.value),
            makerClobLatencyMs: Number(this.makerClobLatencyInput.value),
            userWsLatencyMs: Number(this.userWsLatencyInput.value),
            clobLatencyMode: this.clobLatencyModeSelect.value,
            clobLatencyPreset: this.clobLatencyPresetSelect.value,
            clobLatencyParams: this.collectHeuristicParamsPayload(),
            makerFeeRate: Number(this.makerFeeRateInput.value),
            binanceDelayMs: Number(this.binanceDelayInput.value),
            krakenDelayMs: Number(this.krakenDelayInput.value),
            coinbaseDelayMs: Number(this.coinbaseDelayInput.value),
            strategyParams: Object.keys(overrides).length > 0 ? overrides : null,
            forceNewRun: this.forceNewCheckbox.checked,
            overwriteExistingDays: this.overwriteDaysCheckbox.checked
        };

        this.submitBtn.disabled = true;
        try {
            const job = await submitBacktest(payload);
            this.dialog.close();
            if (this.onSubmitted) {
                await this.onSubmitted(job);
            }
        } catch (err) {
            this.showError(err.message);
        } finally {
            this.submitBtn.disabled = false;
        }
    }

    showError(message) {
        this.errorEl.textContent = message;
        this.errorEl.classList.remove("hidden");
    }

    hideError() {
        this.errorEl.textContent = "";
        this.errorEl.classList.add("hidden");
    }
}

function parseInputValue(raw, type) {
    if (type === "boolean") {
        return raw === "true";
    }
    if (type === "int" || type === "long") {
        if (raw.trim() === "") return undefined;
        const n = Number(raw);
        return Number.isInteger(n) ? n : undefined;
    }
    if (type === "double") {
        if (raw.trim() === "") return undefined;
        const n = Number(raw);
        return Number.isFinite(n) ? n : undefined;
    }
    return raw;
}

function adaptMaxTauMs(defaultMaxTauMs, defaultTimeframe, targetTimeframe) {
    if (!Number.isFinite(defaultMaxTauMs) || !defaultTimeframe || !targetTimeframe || defaultTimeframe === targetTimeframe) {
        return defaultMaxTauMs;
    }
    const defaultDurationMs = defaultTimeframe === "5m" ? 300000 : 900000;
    const targetDurationMs = targetTimeframe === "5m" ? 300000 : 900000;
    const openBufferMs = Math.max(2000, defaultDurationMs - defaultMaxTauMs);
    if (targetDurationMs < defaultDurationMs) {
        if (defaultMaxTauMs < targetDurationMs) {
            return defaultMaxTauMs;
        }
        const adapted = targetDurationMs - Math.min(15000, openBufferMs);
        return Math.max(15000, Math.min(targetDurationMs - 2000, adapted));
    }
    if (defaultMaxTauMs < (defaultDurationMs / 2)) {
        return defaultMaxTauMs;
    }
    const adapted = targetDurationMs - openBufferMs;
    return Math.max(15000, Math.min(targetDurationMs - 2000, adapted));
}

function findTimeframeParamName(meta) {
    if (!meta || !Array.isArray(meta.parameters)) return null;
    for (const candidate of ["timeframe", "timeframeCode", "timeframeLabel"]) {
        if (meta.parameters.some((p) => p.name === candidate)) {
            return candidate;
        }
    }
    return null;
}

function resolveTimeframeFromParams(params) {
    if (!params || typeof params !== "object") return null;
    for (const key of ["timeframe", "timeframeCode", "timeframeLabel"]) {
        const val = params[key];
        if (typeof val === "string") {
            const norm = val.trim().toLowerCase();
            if (norm === "5m" || norm === "15m") {
                return norm;
            }
        }
    }
    return null;
}
