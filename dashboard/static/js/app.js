/**
 * Telemetry Dashboard App Controller
 * Orchestrates API calls, UI interactions, and Chart rendering.
 */

const App = (() => {
  // Global Application State
  const State = {
    currentData: null,
    currentFilteredCalls: null,
    currentGroupBy: '',
    currentErrorsFilter: false,
    currentSort: { col: 'timestamp', dir: 'desc' },
    activeTab: 'overview',
    liveUpdatesEnabled: true,
    refreshRateSeconds: 30,
    tokenMetricType: 'input', // 'input', 'output', 'total'
    modelCosts: null,
    modelMapping: null,
    eInfraEnabled: true,
    liveNodesConfig: null,
    lastServerStatusData: null,
    liveNodesSearchQuery: '',
    liveNodesArchivedOpen: false,
    lastAutoPrunedNames: [],
    
    // Interval References
    intervals: {
      refresh: null,
      serverStatus: null,
      crossCheck: null,
      proxyStatus: null,
      proxyLogs: null
    },
    
    // Proxy Gateway State
    proxyStatus: null,
    runningProxyConfig: null,
    healthData: null,
    routesConfig: null,
    userEditingConfig: false,
    
    // In-Flight Loading Locks & Concurrency Guards
    isControlPanelBundleLoading: false,
    isProxyStatusLoading: false,
    isProxyLogsLoading: false,
    isRawLogStatusLoading: false,
    isHealthLoading: false,
    isCrossCheckLoading: false,
    crossCheckPending: false,
    isLiveTailLoading: false,
    isServerStatusLoading: false,
    isRoutesLoading: false,
    
    // Dropdown Instances
    modelDropdownInstance: null,
    routeDropdownInstance: null,
    allAvailableRoutes: [],
    serverAvailableRoutes: [],
    pendingSavedModels: null,
    pendingSavedRoutes: null,
    
    // Flatpickr Instance
    datePickerInstance: null,
    
    // Abort controller for network query throttling
    activeAbortController: null
  };

  // Browser IndexedDB Cache Management & UI synchronizer
  async function updateCacheStatsUI() {
    try {
      if (typeof TelemetryStore === 'undefined') return;
      const stats = await TelemetryStore.getStorageStats();
      const countEl = document.getElementById('browserCacheCountVal');
      const sizeEl = document.getElementById('browserCacheSizeVal');
      const ttlEl = document.getElementById('browserCacheTtlVal');

      if (countEl) countEl.textContent = stats.count ? stats.count.toLocaleString() : '0';
      if (sizeEl) sizeEl.textContent = `${stats.estimatedSizeMb} MB`;
      if (ttlEl) ttlEl.textContent = `Auto-evicts in ${stats.remainingDays}d`;
    } catch (e) {
      console.warn('Failed to update cache stats UI:', e);
    }
  }

  function setupCacheControl() {
    const clearBtn = document.getElementById('clearBrowserCacheBtn');
    const resyncBtn = document.getElementById('resyncBrowserCacheBtn');
    const alertEl = document.getElementById('browserCacheAlert');

    if (clearBtn) {
      clearBtn.addEventListener('click', async () => {
        try {
          clearBtn.disabled = true;
          clearBtn.textContent = 'Clearing...';
          await TelemetryStore.clearAll();
          if (State.healthData && State.healthData.db_fingerprint) {
            await TelemetryStore.setMeta('db_fingerprint', State.healthData.db_fingerprint);
          }
          await updateCacheStatsUI();
          if (alertEl) {
            alertEl.style.display = 'block';
            alertEl.className = 'proxy-alert success';
            alertEl.textContent = 'Browser IndexedDB cache cleared successfully.';
            setTimeout(() => { alertEl.style.display = 'none'; }, 4000);
          }
          // Non-destructive refresh for active filter range
          await refresh(false);
          await updateCacheStatsUI();
        } catch (e) {
          if (alertEl) {
            alertEl.style.display = 'block';
            alertEl.className = 'proxy-alert error';
            alertEl.textContent = `Failed to clear cache: ${e.message}`;
          }
        } finally {
          clearBtn.disabled = false;
          clearBtn.innerHTML = '🗑 Clear Cache';
        }
      });
    }

    if (resyncBtn) {
      resyncBtn.addEventListener('click', async () => {
        try {
          resyncBtn.disabled = true;
          resyncBtn.textContent = 'Syncing...';
          await TelemetryStore.clearAll();
          if (alertEl) {
            alertEl.style.display = 'block';
            alertEl.className = 'proxy-alert success';
            alertEl.textContent = 'Re-syncing complete dataset from server...';
          }
          await refresh(true);
          await updateCacheStatsUI();
          if (alertEl) {
            alertEl.textContent = 'Data lake synchronized successfully.';
            setTimeout(() => { alertEl.style.display = 'none'; }, 4000);
          }
        } catch (e) {
          if (alertEl) {
            alertEl.style.display = 'block';
            alertEl.className = 'proxy-alert error';
            alertEl.textContent = `Sync failed: ${e.message}`;
          }
        } finally {
          resyncBtn.disabled = false;
          resyncBtn.innerHTML = '🔄 Full Re-sync';
        }
      });
    }
  }

  function getSelectedDateRange() {
    const activeRangeBtn = document.querySelector('[data-range].active');
    if (activeRangeBtn) {
      const range = activeRangeBtn.dataset.range;
      const now = new Date();
      let fromDateVal = null;
      if (range === '1h') fromDateVal = new Date(now.getTime() - 3600000);
      else if (range === '6h') fromDateVal = new Date(now.getTime() - 6 * 3600000);
      else if (range === '24h') fromDateVal = new Date(now.getTime() - 24 * 3600000);
      else if (range === '7d') fromDateVal = new Date(now.getTime() - 7 * 86400000);

      if (fromDateVal) {
        if (State.datePickerInstance) {
          State.datePickerInstance.setDate([fromDateVal, now], false);
        }
        return {
          from: fromDateVal.toISOString(),
          to: now.toISOString()
        };
      }
    }

    let fromVal = '';
    let toVal = '';
    if (State.datePickerInstance && State.datePickerInstance.selectedDates.length === 2) {
      fromVal = UI.toLocalISOString(State.datePickerInstance.selectedDates[0]);
      toVal = UI.toLocalISOString(State.datePickerInstance.selectedDates[1]);
    }
    return { from: fromVal, to: toVal };
  }

  function setQuickRange(range, triggerRefresh = true) {
    const now = new Date();
    let fromDateVal = null;
    if (range === '1h') fromDateVal = new Date(now.getTime() - 3600000);
    else if (range === '6h') fromDateVal = new Date(now.getTime() - 6 * 3600000);
    else if (range === '24h') fromDateVal = new Date(now.getTime() - 24 * 3600000);
    else if (range === '7d') fromDateVal = new Date(now.getTime() - 7 * 86400000);

    if (State.datePickerInstance) {
      State.datePickerInstance.setDate([fromDateVal, now], false);
    }
    
    document.querySelectorAll('[data-range]').forEach(btn => {
      btn.classList.toggle('active', btn.dataset.range === range);
    });
    
    saveFiltersToLocalStorage();
    if (triggerRefresh) {
      refresh(false);
    }
  }

  function collectAvailableRoutes(calls, serverAvailableRoutes, routesConfig) {
    const routes = new Set();
    if (Array.isArray(serverAvailableRoutes)) {
      serverAvailableRoutes.forEach(r => {
        if (r) routes.add(String(r));
      });
    }
    if (Array.isArray(calls)) {
      calls.forEach(c => {
        if (c && c.route_name) routes.add(String(c.route_name));
      });
    }
    if (routesConfig) {
      if (Array.isArray(routesConfig.routes)) {
        routesConfig.routes.forEach(r => {
          if (r && r.name) routes.add(String(r.name));
        });
      }
      if (routesConfig.default_route && routesConfig.default_route.name) {
        routes.add(String(routesConfig.default_route.name));
      }
    }
    return [...routes].sort((a, b) => a.localeCompare(b));
  }

  function syncRouteDropdown(calls, savedSelectedRoutes = null) {
    const merged = collectAvailableRoutes(calls, State.serverAvailableRoutes, State.routesConfig);
    State.allAvailableRoutes = merged;
    if (!State.routeDropdownInstance) {
      const initial = savedSelectedRoutes !== null ? savedSelectedRoutes : State.pendingSavedRoutes;
      State.pendingSavedRoutes = null;
      State.routeDropdownInstance = UI.setupRouteDropdown(merged, () => {
        saveFiltersToLocalStorage();
        renderTelemetry(State.currentData);
        loadCrossCheck();
      }, initial);
    } else if (State.routeDropdownInstance.updateRoutes) {
      State.routeDropdownInstance.updateRoutes(merged);
    }
  }

  function mergeServerAvailableRoutes(routes) {
    if (!Array.isArray(routes) || routes.length === 0) return;
    State.serverAvailableRoutes = [...new Set([...(State.serverAvailableRoutes || []), ...routes.filter(Boolean)])];
    if (State.routeDropdownInstance) {
      syncRouteDropdown(State.currentData ? State.currentData.calls : []);
    }
  }

  function saveFiltersToLocalStorage() {
    const selectedModels = State.modelDropdownInstance ? State.modelDropdownInstance.getSelectedModels() : [];
    const selectedRoutes = State.routeDropdownInstance ? State.routeDropdownInstance.getActiveFilterRoutes() : [];
    const dateRange = getSelectedDateRange();
    
    const activeRangeBtn = document.querySelector('[data-range].active');
    const quickRange = activeRangeBtn ? activeRangeBtn.dataset.range : '';

    const filters = {
      activeTab: State.activeTab,
      selectedModels: selectedModels,
      selectedRoutes: selectedRoutes,
      fromDate: dateRange.from,
      toDate: dateRange.to,
      quickRange: quickRange,
      errorsFilter: State.currentErrorsFilter,
      groupBy: State.currentGroupBy,
      liveUpdatesEnabled: State.liveUpdatesEnabled,
      eInfraEnabled: State.eInfraEnabled
    };
    
    localStorage.setItem('telemetry_dashboard_filters', JSON.stringify(filters));
  }

  function loadFiltersFromLocalStorage() {
    try {
      const saved = localStorage.getItem('telemetry_dashboard_filters');
      if (!saved) return null;
      return JSON.parse(saved);
    } catch (e) {
      console.error('Failed to load filters from localStorage', e);
      return null;
    }
  }

  function applyFilters(savedFilters) {
    if (!savedFilters) return;
    
    State.currentErrorsFilter = !!savedFilters.errorsFilter;
    document.querySelectorAll('[data-errors]').forEach(btn => {
      const isErrorsOnlyBtn = btn.dataset.errors === '1';
      if (isErrorsOnlyBtn === State.currentErrorsFilter) {
        btn.classList.add('active');
      } else {
        btn.classList.remove('active');
      }
    });

    State.currentGroupBy = savedFilters.groupBy || '';
    document.querySelectorAll('[data-group]').forEach(btn => {
      if (btn.dataset.group === State.currentGroupBy) {
        btn.classList.add('active');
      } else {
        btn.classList.remove('active');
      }
    });
    
    const rawTableCard = document.getElementById('rawCallsTableCard');
    const groupedTableCard = document.getElementById('groupedCallsTableCard');
    if (State.currentGroupBy) {
      if (rawTableCard) rawTableCard.style.display = 'none';
      if (groupedTableCard) groupedTableCard.style.display = 'block';
      const titleText = document.getElementById('groupedTableTitle');
      if (titleText) {
        titleText.textContent = `Grouped Summary: By ${State.currentGroupBy.charAt(0).toUpperCase() + State.currentGroupBy.slice(1)}`;
      }
    } else {
      if (rawTableCard) rawTableCard.style.display = 'block';
      if (groupedTableCard) groupedTableCard.style.display = 'none';
    }

    if (savedFilters.liveUpdatesEnabled !== undefined) {
      State.liveUpdatesEnabled = !!savedFilters.liveUpdatesEnabled;
      const liveToggle = document.getElementById('liveUpdatesToggle');
      if (liveToggle) {
        liveToggle.checked = State.liveUpdatesEnabled;
      }
      const statusText = document.getElementById('liveStatusText');
      const dot = document.getElementById('liveStatusDot');
      if (State.liveUpdatesEnabled) {
        if (statusText) statusText.textContent = 'Auto updates active';
        if (dot) dot.classList.remove('paused');
      } else {
        if (statusText) statusText.textContent = 'Auto updates paused';
        if (dot) dot.classList.add('paused');
      }
    }

    if (savedFilters.eInfraEnabled !== undefined) {
      State.eInfraEnabled = !!savedFilters.eInfraEnabled;
      const eInfraToggle = document.getElementById('eInfraToggle');
      if (eInfraToggle) {
        eInfraToggle.checked = State.eInfraEnabled;
      }
    }

    if (State.datePickerInstance) {
      if (savedFilters.quickRange) {
        const range = savedFilters.quickRange;
        const now = new Date();
        let fromDateVal = null;
        if (range === '1h') fromDateVal = new Date(now.getTime() - 3600000);
        else if (range === '6h') fromDateVal = new Date(now.getTime() - 6 * 3600000);
        else if (range === '24h') fromDateVal = new Date(now.getTime() - 24 * 3600000);
        else if (range === '7d') fromDateVal = new Date(now.getTime() - 7 * 86400000);
        
        State.datePickerInstance.setDate([fromDateVal, now], false);
        document.querySelectorAll('[data-range]').forEach(btn => {
          btn.classList.toggle('active', btn.dataset.range === range);
        });
      } else if (savedFilters.fromDate && savedFilters.toDate) {
        document.querySelectorAll('[data-range]').forEach(btn => btn.classList.remove('active'));
        State.datePickerInstance.setDate([new Date(savedFilters.fromDate), new Date(savedFilters.toDate)], false);
      }
    }

    if (savedFilters.activeTab) {
      switchTab(savedFilters.activeTab, false);
    } else {
      switchTab('overviewTab', false);
    }
  }

  function computeSummary(calls) {
    let totalCalls = 0;
    let totalInput = 0;
    let totalOutput = 0;
    let ttfbSum = 0;
    let ttfbCount = 0;
    let rttSum = 0;
    let rttCount = 0;
    let tpsOutputTokens = 0;
    let tpsTotalMs = 0;
    let errors = 0;
    let firstCall = null;
    let lastCall = null;

    calls.forEach(c => {
      const cnt = c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1;
      totalCalls += cnt;
      totalInput += (c.input_tokens || 0);
      totalOutput += (c.output_tokens || 0);
      
      if (c.ttfb_ms !== null && c.ttfb_ms !== undefined) {
        ttfbSum += c.ttfb_ms * cnt;
        ttfbCount += cnt;
      }
      if (c.total_ms !== null && c.total_ms !== undefined) {
        rttSum += c.total_ms * cnt;
        rttCount += cnt;
      }
      if ((c.output_tokens || 0) > 0 && (c.total_ms || 0) > 0) {
        tpsOutputTokens += (c.output_tokens || 0);
        tpsTotalMs += (c.total_ms || 0) * cnt;
      }
      if (c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300))) {
        errors += cnt;
      }
      if (!firstCall || c.timestamp < firstCall) firstCall = c.timestamp;
      if (!lastCall || c.timestamp > lastCall) lastCall = c.timestamp;
    });

    return {
      calls: totalCalls,
      total_input: totalInput,
      total_output: totalOutput,
      avg_ttfb: ttfbCount ? (ttfbSum / ttfbCount) : 0,
      avg_rtt: rttCount ? (rttSum / rttCount) : 0,
      avg_tps: tpsTotalMs > 0 ? (tpsOutputTokens / (tpsTotalMs / 1000)) : 0,
      errors: errors,
      first_call: firstCall,
      last_call: lastCall
    };
  }

  function aggregateCalls(calls, groupBy) {
    if (!groupBy) return [];

    const groups = {};
    calls.forEach(c => {
      let key = '';
      if (groupBy === 'model') {
        key = c.model || 'System / Non-Inference';
      } else if (groupBy === 'hour') {
        const d = new Date(c.timestamp);
        const yr = d.getFullYear();
        const mo = String(d.getMonth() + 1).padStart(2, '0');
        const dy = String(d.getDate()).padStart(2, '0');
        const hr = String(d.getHours()).padStart(2, '0');
        key = `${yr}-${mo}-${dy}T${hr}:00:00`;
      } else if (groupBy === 'day') {
        const d = new Date(c.timestamp);
        const yr = d.getFullYear();
        const mo = String(d.getMonth() + 1).padStart(2, '0');
        const dy = String(d.getDate()).padStart(2, '0');
        key = `${yr}-${mo}-${dy}`;
      } else if (groupBy === 'call_type') {
        key = c.call_type || 'chat';
      }

      if (!groups[key]) {
        groups[key] = {
          key: key,
          calls: 0,
          total_input: 0,
          total_output: 0,
          ttfbSum: 0,
          ttfbCount: 0,
          ttfbMax: 0,
          rttSum: 0,
          rttCount: 0,
          rttMax: 0,
          tpsOutputTokens: 0,
          tpsTotalMs: 0,
          loadSum: 0,
          loadCount: 0,
          errors: 0
        };
      }

      const g = groups[key];
      const cnt = c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1;
      g.calls += cnt;
      g.total_input += (c.input_tokens || 0);
      g.total_output += (c.output_tokens || 0);

      if (c.ttfb_ms !== null && c.ttfb_ms !== undefined) {
        g.ttfbSum += c.ttfb_ms * cnt;
        g.ttfbCount += cnt;
        if (c.ttfb_ms > g.ttfbMax) g.ttfbMax = c.ttfb_ms;
      }
      if (c.total_ms !== null && c.total_ms !== undefined) {
        g.rttSum += c.total_ms * cnt;
        g.rttCount += cnt;
        if (c.total_ms > g.rttMax) g.rttMax = c.total_ms;
      }
      if ((c.output_tokens || 0) > 0 && (c.total_ms || 0) > 0) {
        g.tpsOutputTokens += (c.output_tokens || 0);
        g.tpsTotalMs += (c.total_ms || 0) * cnt;
      }
      if (c.server_running !== null && c.server_running !== undefined) {
        g.loadSum += c.server_running * cnt;
        g.loadCount += cnt;
      }
      if (c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300))) {
        g.errors += cnt;
      }
    });

    const resultList = Object.values(groups).map(g => {
      const res = {
        calls: g.calls,
        total_input: g.total_input,
        total_output: g.total_output,
        avg_ttfb: g.ttfbCount ? (g.ttfbSum / g.ttfbCount) : 0,
        max_ttfb: g.ttfbMax,
        avg_rtt: g.rttCount ? (g.rttSum / g.rttCount) : 0,
        max_rtt: g.rttMax,
        avg_tps: g.tpsTotalMs > 0 ? (g.tpsOutputTokens / (g.tpsTotalMs / 1000)) : 0,
        avg_load: g.loadCount ? (g.loadSum / g.loadCount) : null,
        errors: g.errors
      };

      if (groupBy === 'model') res.model = g.key;
      else if (groupBy === 'hour') res.hour = g.key;
      else if (groupBy === 'day') res.day = g.key;
      else if (groupBy === 'call_type') res.call_type = g.key;

      return res;
    });

    if (groupBy === 'model') {
      resultList.sort((a, b) => (b.total_input || 0) - (a.total_input || 0));
    }

    return resultList;
  }

  function resolveRouteForModel(modelName, routesConfig) {
    // Mirrors ModelRouter.resolve_chain(): the default route is an ordinary route competing on
    // its own pattern / exclude pattern / priority. Returns the highest-priority match.
    if (!modelName || !routesConfig) return null;
    const cleanName = String(modelName).trim();
    const all = [...(routesConfig.routes || [])];
    if (routesConfig.default_route) all.push({ ...routesConfig.default_route, is_default: true });
    const sortedRoutes = all
      .filter(r => r && r.enabled !== false)
      .sort((a, b) => (b.priority ?? 0) - (a.priority ?? 0));
    for (const r of sortedRoutes) {
      if (r.exclude_pattern) {
        try {
          if (new RegExp(r.exclude_pattern, 'i').test(cleanName)) continue;
        } catch(e) {}
      }
      const fallbackName = r.is_default ? 'Default Upstream' : 'Custom Route';
      if (!r.pattern || r.pattern === '.*') {
        return r.name || fallbackName;
      }
      try {
        if (new RegExp(r.pattern, 'i').test(cleanName)) {
          return r.name || fallbackName;
        }
      } catch(e) {}
    }
    return null;
  }
  window.resolveRouteForModel = resolveRouteForModel;

  function renderTelemetry(data) {
    if (!data) return;

    const dateRange = getSelectedDateRange();
    const minTime = dateRange.from ? new Date(dateRange.from).getTime() : null;
    const maxTime = dateRange.to ? new Date(dateRange.to).getTime() : null;
    const timeRange = { minTime, maxTime: maxTime || new Date().getTime() };

    const selectedModels = State.modelDropdownInstance ? State.modelDropdownInstance.getSelectedModels() : [];
    
    let filteredCalls = (data.calls || []).map(c => {
      if (State.modelMapping && c.model) {
        const canonical = resolveCanonicalModel(c.model, c.timestamp, State.modelMapping);
        if (canonical && canonical !== c.model) {
          c.model = canonical;
        }
      }
      if (!c.route_name && c.model && State.routesConfig) {
        const resolvedName = resolveRouteForModel(c.model, State.routesConfig);
        if (resolvedName) {
          c.route_name = resolvedName;
        }
      }
      return c;
    });

    if (!State.modelDropdownInstance && Array.isArray(State.allAvailableModels) && State.allAvailableModels.length > 0) {
      const initialModels = State.pendingSavedModels;
      State.pendingSavedModels = null;
      State.modelDropdownInstance = UI.setupCustomDropdown(State.allAvailableModels, () => {
        saveFiltersToLocalStorage();
        renderTelemetry(State.currentData);
      }, initialModels);
    }
    syncRouteDropdown(filteredCalls);
    const selectedRoutes = State.routeDropdownInstance ? State.routeDropdownInstance.getActiveFilterRoutes() : [];

    if (minTime) {
      filteredCalls = filteredCalls.filter(c => {
        const t = new Date(c.timestamp).getTime();
        return !isNaN(t) && t >= minTime;
      });
    }
    if (maxTime) {
      filteredCalls = filteredCalls.filter(c => {
        const t = new Date(c.timestamp).getTime();
        return !isNaN(t) && t <= maxTime;
      });
    }
    if (selectedModels.length > 0) {
      filteredCalls = filteredCalls.filter(c => c.model && selectedModels.includes(c.model));
    }
    if (selectedRoutes.length > 0) {
      filteredCalls = filteredCalls.filter(c => c.route_name && selectedRoutes.includes(c.route_name));
    }
    if (State.currentErrorsFilter) {
      filteredCalls = filteredCalls.filter(c => Boolean(c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300))));
    }

    const summary = computeSummary(filteredCalls);
    UI.renderSummary(summary);

    let groups = [];
    if (State.currentGroupBy) {
      groups = aggregateCalls(filteredCalls, State.currentGroupBy);
      UI.renderGroupedTable(groups, State.currentGroupBy);
    } else {
      UI.renderCallsTable(filteredCalls, State.currentSort.col, State.currentSort.dir);
    }

    enrichCallsWithCosts(filteredCalls);
    State.currentFilteredCalls = filteredCalls;

    const isUserFiltered = selectedModels.length > 0 || selectedRoutes.length > 0;
    TelemetryCharts.renderAll(filteredCalls, State.tokenMetricType, timeRange, isUserFiltered);

    UI.renderCostSummary(filteredCalls, State.modelCosts);
    UI.renderCostTables(filteredCalls, State.modelCosts, State.currentGroupBy);
    TelemetryCharts.renderCostCharts(filteredCalls, State.modelCosts, timeRange, isUserFiltered);

    const hourData = UI.renderPerformanceAnalyzer(filteredCalls);
    if (hourData) {
      TelemetryCharts.renderAnalyzerCharts(hourData, filteredCalls, timeRange, isUserFiltered);
    } else if (TelemetryCharts.clearAnalyzerCharts) {
      TelemetryCharts.clearAnalyzerCharts();
    }

    const modelStatsData = {
      groups: aggregateCalls(filteredCalls, 'model'),
      available_models: data.available_models || []
    };
    UI.renderModelTable(modelStatsData, State.currentGroupBy, filteredCalls);

    if (data.proxy_stats !== undefined) {
      UI.renderCrossCheck(data);
    }

    const statusText = document.getElementById('liveStatusText');
    if (statusText && State.liveUpdatesEnabled) {
      statusText.textContent = `Last updated: ${new Date().toLocaleTimeString([], { hour12: false })}`;
    }
  }

  function showLoadingOverlays() {
    // If we already have loaded data, keep existing UI on screen without destroying the DOM
    if (State.currentData && State.currentData.calls && State.currentData.calls.length > 0) {
      const statusText = document.getElementById('liveStatusText');
      if (statusText) statusText.textContent = 'Syncing data...';
      return;
    }

    const spinner = `<div class="loading-overlay" style="display: flex;"><div class="spinner"></div><span>Retrieving data...</span></div>`;
    
    const summaryBar = document.getElementById('summaryBar');
    if (summaryBar) summaryBar.innerHTML = spinner;
    
    const costSummaryBar = document.getElementById('costSummaryBar');
    if (costSummaryBar) costSummaryBar.innerHTML = spinner;
    
    const duelContainer = document.getElementById('modelDuelContainer');
    if (duelContainer) duelContainer.innerHTML = spinner;

    const crossCheck = document.getElementById('crossCheckSection');
    if (crossCheck) crossCheck.innerHTML = spinner;

    const callsBody = document.querySelector('#callsTable tbody');
    if (callsBody) callsBody.innerHTML = '<tr><td colspan="12" class="loading" style="text-align:center;">Retrieving telemetry data...</td></tr>';
  }

  function showErrorState(err) {
    const errorMsg = `<div class="tag tag-error" style="padding: 12px; margin: 10px; width: 100%; text-align: center;">Sync Error: ${err.message || err}</div>`;
    
    const summaryBar = document.getElementById('summaryBar');
    if (summaryBar) summaryBar.innerHTML = errorMsg;

    const statusText = document.getElementById('liveStatusText');
    if (statusText) statusText.textContent = 'Sync Error';
  }

  /**
   * Initialize Dashboard
   */
  async function init() {
    setupTabNavigation();
    setupProxyControl();
    setupFilters();
    setupToggleSwitches();
    setupCacheControl();

    try {
      if (typeof TelemetryStore !== 'undefined') {
        await TelemetryStore.init();
        updateCacheStatsUI();
      }
    } catch (e) {
      console.warn('TelemetryStore initialization failed, falling back:', e);
    }
    
    try {
      const savedNodes = localStorage.getItem('telemetry_dashboard_live_nodes_config');
      if (savedNodes) {
        State.liveNodesConfig = TelemetryLiveNodes.normalizeSavedConfig(JSON.parse(savedNodes));
      }
    } catch (e) {
      console.warn('Failed to load live nodes config', e);
    }
    
    const savedFilters = loadFiltersFromLocalStorage();
    
    if (savedFilters) {
      applyFilters(savedFilters);
    } else {
      setQuickRange('24h', false);
      switchTab('overviewTab');
    }

    const savedSelectedModels = savedFilters ? (savedFilters.selectedModels || []) : null;
    const savedSelectedRoutes = (savedFilters && Array.isArray(savedFilters.selectedRoutes) && savedFilters.selectedRoutes.length > 0)
      ? savedFilters.selectedRoutes
      : null;

    await performInitialLoad(savedSelectedModels, savedSelectedRoutes);
    startIntervals();
  }

  /**
   * Set Up Tabs Switcher (with support for programmatic switching)
   */
  function switchTab(tabId, saveToStorage = true) {
    // Map legacy tab IDs to controlPanelTab if needed
    if (tabId === 'proxyTab' || tabId === 'diagnosticsTab' || tabId === 'crossCheckTab') {
      tabId = 'controlPanelTab';
    }

    const previousTab = State.activeTab;
    // If moving away from controlPanelTab without restarting, discard unapplied edits
    if (previousTab === 'controlPanelTab' && tabId !== 'controlPanelTab') {
      resetProxyConfigInputs();
    }

    const btn = document.querySelector(`.tab-btn[data-tab="${tabId}"]`);
    if (!btn) return;

    document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.tab-content').forEach(c => c.classList.remove('active'));

    btn.classList.add('active');
    const contentEl = document.getElementById(tabId);
    if (contentEl) contentEl.classList.add('active');

    State.activeTab = tabId;
    if (saveToStorage) {
      saveFiltersToLocalStorage();
    }

    // Only show telemetry filter controls and summary KPI cards on telemetry tabs
    const isTelemetryTab = ['overviewTab', 'tablesTab', 'analyzerTab', 'costsTab'].includes(tabId);
    const controlsCard = document.querySelector('.controls-card');
    const summaryBar = document.getElementById('summaryBar');

    if (controlsCard) {
      controlsCard.style.display = isTelemetryTab ? '' : 'none';
    }
    if (summaryBar) {
      summaryBar.style.display = isTelemetryTab ? '' : 'none';
    }

    if (tabId === 'controlPanelTab') {
      loadControlPanelBundle(true);
    }
  }

  function setupTabNavigation() {
    document.querySelectorAll('.tab-btn').forEach(btn => {
      btn.addEventListener('click', () => {
        const tabId = btn.dataset.tab;
        if (tabId) switchTab(tabId);
      });
    });

    // Mobile Navigation Sidebar Toggle
    const hamburger = document.getElementById('hamburgerMenuBtn');
    const navTabs = document.querySelector('.nav-tabs');
    const backdrop = document.getElementById('sidebarBackdrop');
    
    if (hamburger && navTabs && backdrop) {
      const toggleSidebar = () => {
        const isOpen = navTabs.classList.toggle('open');
        hamburger.classList.toggle('open', isOpen);
        backdrop.classList.toggle('open', isOpen);
      };
      
      const closeSidebar = () => {
        navTabs.classList.remove('open');
        hamburger.classList.remove('open');
        backdrop.classList.remove('open');
      };
      
      hamburger.addEventListener('click', toggleSidebar);
      backdrop.addEventListener('click', closeSidebar);
      
      // Close sidebar when any tab button is clicked
      document.querySelectorAll('.nav-tabs .tab-btn').forEach(btn => {
        btn.addEventListener('click', closeSidebar);
      });
    }
  }

  /**
   * Initial models fetch to populate checkbox filter
   */
  async function loadAvailableModels(savedSelectedModels = []) {
    try {
      const data = await TelemetryAPI.query({ limit: 1 });
      let availableModels = data.available_models || [];
      if (State.modelMapping) {
        availableModels = [...new Set(availableModels.map(m => resolveCanonicalModel(m, null, State.modelMapping)))].sort();
      }
      State.allAvailableModels = availableModels;
      State.modelDropdownInstance = UI.setupCustomDropdown(availableModels, () => {
        saveFiltersToLocalStorage();
        renderTelemetry(State.currentData);
      }, savedSelectedModels);
    } catch (e) {
      console.error('Failed to load initial models filter', e);
    }
  }

  function normalizeModelCostsConfig(rawCosts) {
    return TelemetryCosts.normalizeModelCostsConfig(rawCosts);
  }

  function getModelCostForCall(normalizedCosts, rawModel, callTimestamp) {
    return TelemetryCosts.getModelCostForCall(normalizedCosts, rawModel, callTimestamp);
  }

  function enrichCallsWithCosts(calls) {
    if (!calls || !State.modelCosts) return;
    State.normalizedModelCosts = TelemetryCosts.enrichCallsWithCosts(
      calls,
      State.modelCosts,
      State.normalizedModelCosts
    );
  }

  /**
   * Performs the initial full loading pipeline
   */
  async function loadCosts() {
    try {
      State.modelCosts = await TelemetryAPI.getCosts();
      State.normalizedModelCosts = normalizeModelCostsConfig(State.modelCosts);
    } catch (e) {
      console.error('Failed to load model costs config', e);
    }
  }

  function resolveCanonicalModel(modelName, timestamp, mapping) {
    if (!modelName) return modelName;
    if (!mapping) return modelName;
    const mLower = String(modelName).toLowerCase().trim();
    
    let target = mapping[mLower];
    if (target === undefined) {
      for (const [k, v] of Object.entries(mapping)) {
        if (k.toLowerCase().trim() === mLower) {
          target = v;
          break;
        }
      }
    }
    if (target === undefined) return modelName;
    if (typeof target === 'string') return target;
    if (typeof target === 'object' && target !== null && !Array.isArray(target)) {
      const sortedDates = Object.keys(target).sort();
      if (sortedDates.length === 0) return modelName;
      if (!timestamp) return target[sortedDates[sortedDates.length - 1]];
      const tsDate = String(timestamp).slice(0, 10);
      let matched = sortedDates[0];
      for (const d of sortedDates) {
        if (d <= tsDate) matched = d;
        else break;
      }
      return target[matched] || modelName;
    }
    if (Array.isArray(target)) return target[0] || modelName;
    return modelName;
  }

  async function loadModelMapping() {
    try {
      const mapping = await TelemetryAPI.getModelMapping();
      if (mapping && typeof mapping === 'object') {
        State.modelMapping = mapping;
      }
    } catch (e) {
      console.warn('Failed to load model mapping from server:', e);
    }
  }

  async function performInitialLoad(savedSelectedModels = [], savedSelectedRoutes = null) {
    try {
      const bundle = await TelemetryAPI.getDashboardBundle();
      if (bundle) {
        if (bundle.model_mapping) State.modelMapping = bundle.model_mapping;
        if (bundle.model_costs) State.modelCosts = bundle.model_costs;
        if (bundle.routes) State.routesConfig = bundle.routes;
        if (bundle.health) {
          State.healthData = bundle.health;
          if (UI.renderHealth) UI.renderHealth(bundle.health);
          updateDbMaintenanceCard(bundle.health);
          await syncDbFingerprint(bundle.health.db_fingerprint);
        }
        if (bundle.proxy_status) {
          State.proxyStatus = bundle.proxy_status;
          const data = bundle.proxy_status;
          const defUpstream = (bundle.routes && bundle.routes.default_route && bundle.routes.default_route.upstream_url) || data.upstream || 'https://openrouter.ai/api/v1';
          const activeTokenLimit = resolveRawTokenLimit(
            data.token_limit,
            data.token_budget?.daily_limit,
            data.health?.token_budget?.daily_limit
          );
          State.runningProxyConfig = {
            port: data.port || 9090,
            host: data.host || '0.0.0.0',
            token_limit: activeTokenLimit,
            upstream: defUpstream
          };
          const portInput = document.getElementById('proxyConfigPort');
          const hostInput = document.getElementById('proxyConfigHost');
          const tokenLimitInput = document.getElementById('proxyConfigTokenLimit');
          const upstreamInput = document.getElementById('proxyConfigUpstream');
          if (portInput) portInput.value = data.port || 9090;
          if (hostInput) hostInput.value = data.host || '0.0.0.0';
          if (tokenLimitInput) tokenLimitInput.value = formatTokenLimitToMillion(activeTokenLimit);
          if (upstreamInput) upstreamInput.value = defUpstream;

          UI.renderProxyStatus(data);
          updateProxyConfigDirtyState();
        }
      }
    } catch (e) {
      console.warn('Dashboard bundle load deferred:', e);
    }
    State.pendingSavedModels = savedSelectedModels;
    State.pendingSavedRoutes = savedSelectedRoutes;
    await refresh();
    if (!State.modelDropdownInstance && State.allAvailableModels && State.allAvailableModels.length > 0) {
      const initialModels = State.pendingSavedModels;
      State.pendingSavedModels = null;
      State.modelDropdownInstance = UI.setupCustomDropdown(State.allAvailableModels, () => {
        saveFiltersToLocalStorage();
        renderTelemetry(State.currentData);
      }, initialModels);
    }
    if (!State.routeDropdownInstance) {
      syncRouteDropdown(State.currentData ? State.currentData.calls : []);
    }
    loadCrossCheck();
  }

  /**
   * Setup filter listeners (Group By, Date, Errors, Token Metrics)
   */
  function setupFilters() {
    // Ensure Model & Route dropdown toggles are active immediately
    UI.bindDropdownToggle('modelSelectWrapper', 'modelSelectTrigger');
    UI.bindDropdownToggle('routeSelectWrapper', 'routeSelectTrigger');

    // Initialize Flatpickr range picker
    State.datePickerInstance = flatpickr("#dateRangePicker", {
      mode: "range",
      enableTime: true,
      dateFormat: "Y-m-d H:i",
      time_24hr: true,
      onChange: function(selectedDates, dateStr, instance) {
        if (selectedDates.length === 2) {
          // Clear active class from quick range buttons since dates were custom-selected
          document.querySelectorAll('[data-range]').forEach(b => b.classList.remove('active'));
          saveFiltersToLocalStorage();
          refresh(false);
        }
      }
    });

    document.querySelectorAll('[data-range]').forEach(btn => {
      btn.addEventListener('click', () => {
        const range = btn.dataset.range;
        setQuickRange(range);
      });
    });

    document.querySelectorAll('[data-group]').forEach(btn => {
      btn.addEventListener('click', () => {
        document.querySelectorAll('[data-group]').forEach(b => b.classList.remove('active'));
        btn.classList.add('active');
        
        State.currentGroupBy = btn.dataset.group;
        saveFiltersToLocalStorage();

        const rawTableCard = document.getElementById('rawCallsTableCard');
        const groupedTableCard = document.getElementById('groupedCallsTableCard');
        
        if (State.currentGroupBy) {
          if (rawTableCard) rawTableCard.style.display = 'none';
          if (groupedTableCard) groupedTableCard.style.display = 'block';
          const titleText = document.getElementById('groupedTableTitle');
          if (titleText) {
            titleText.textContent = `Grouped Summary: By ${State.currentGroupBy.charAt(0).toUpperCase() + State.currentGroupBy.slice(1)}`;
          }
          if (State.activeTab === 'overviewTab') {
            switchTab('tablesTab');
          }
        } else {
          if (rawTableCard) rawTableCard.style.display = 'block';
          if (groupedTableCard) groupedTableCard.style.display = 'none';
          if (State.activeTab === 'tablesTab') {
            switchTab('overviewTab');
          }
        }

        renderTelemetry(State.currentData);
      });
    });

    document.querySelectorAll('[data-errors]').forEach(btn => {
      btn.addEventListener('click', () => {
        document.querySelectorAll('[data-errors]').forEach(b => b.classList.remove('active'));
        btn.classList.add('active');
        
        State.currentErrorsFilter = btn.dataset.errors === '1';
        saveFiltersToLocalStorage();
        renderTelemetry(State.currentData);
      });
    });

    document.querySelectorAll('[data-token-metric]').forEach(btn => {
      btn.addEventListener('click', () => {
        document.querySelectorAll('[data-token-metric]').forEach(b => b.classList.remove('active'));
        btn.classList.add('active');
        
        State.tokenMetricType = btn.dataset.tokenMetric;
        saveFiltersToLocalStorage();
        if (State.currentFilteredCalls) {
          const dateRange = getSelectedDateRange();
          const minTime = dateRange.from ? new Date(dateRange.from).getTime() : null;
          const maxTime = dateRange.to ? new Date(dateRange.to).getTime() : new Date().getTime();
          const timeRange = { minTime, maxTime };
          const selectedModels = State.modelDropdownInstance ? State.modelDropdownInstance.getSelectedModels() : [];
          const selectedRoutes = State.routeDropdownInstance ? State.routeDropdownInstance.getActiveFilterRoutes() : [];
          const isUserFiltered = selectedModels.length > 0 || selectedRoutes.length > 0;
          TelemetryCharts.renderTokenChart(State.currentFilteredCalls, State.tokenMetricType, timeRange, isUserFiltered);
        }
      });
    });

    document.querySelectorAll('#callsTable th[data-sort]').forEach(th => {
      th.addEventListener('click', () => {
        const col = th.dataset.sort;
        if (State.currentSort.col === col) {
          State.currentSort.dir = State.currentSort.dir === 'asc' ? 'desc' : 'asc';
        } else {
          State.currentSort.col = col;
          State.currentSort.dir = 'desc';
        }
        
        document.querySelectorAll('#callsTable th[data-sort]').forEach(header => {
          let text = header.textContent.replace(/[▲▼]/g, '').trim();
          if (header.dataset.sort === State.currentSort.col) {
            text += State.currentSort.dir === 'asc' ? ' ▲' : ' ▼';
          }
          header.textContent = text;
        });

        if (State.currentFilteredCalls) {
          UI.renderCallsTable(State.currentFilteredCalls, State.currentSort.col, State.currentSort.dir);
        }
      });
    });

    const refreshBtn = document.getElementById('manualRefreshBtn');
    if (refreshBtn) {
      refreshBtn.addEventListener('click', async () => {
        if (refreshBtn.disabled) return;
        try {
          refreshBtn.disabled = true;
          refreshBtn.style.opacity = '0.6';
          refreshBtn.style.cursor = 'wait';
          await Promise.allSettled([
            refresh(),
            loadProxyStatus(),
            State.eInfraEnabled ? loadServerStatus() : Promise.resolve(),
            loadCrossCheck()
          ]);
        } catch (e) {
          console.warn('Manual refresh failed:', e);
        } finally {
          refreshBtn.disabled = false;
          refreshBtn.style.opacity = '1';
          refreshBtn.style.cursor = 'pointer';
        }
      });
    }
  }

  /**
   * Set Up Toggle Switches (Live Updates, Refresh Interval rate)
   */
  function setupToggleSwitches() {
    const liveToggle = document.getElementById('liveUpdatesToggle');
    if (liveToggle) {
      liveToggle.addEventListener('change', (e) => {
        State.liveUpdatesEnabled = e.target.checked;
        saveFiltersToLocalStorage();
        const statusText = document.getElementById('liveStatusText');
        const dot = document.getElementById('liveStatusDot');
        
        if (State.liveUpdatesEnabled) {
          if (statusText) statusText.textContent = 'Auto updates active';
          if (dot) dot.classList.remove('paused');
          startTelemetryIntervals();
          syncLiveTail();
        } else {
          if (statusText) statusText.textContent = 'Auto updates paused';
          if (dot) dot.classList.add('paused');
          stopTelemetryIntervals();
        }
      });
    }

    const eInfraToggle = document.getElementById('eInfraToggle');
    if (eInfraToggle) {
      eInfraToggle.addEventListener('change', (e) => {
        State.eInfraEnabled = e.target.checked;
        saveFiltersToLocalStorage();
        loadServerStatus();
        startTelemetryIntervals();
      });
    }

    setupLiveNodesModal();
  }

  function closeLiveNodesModal() {
    const modal = document.getElementById('liveNodesModal');
    if (!modal || !modal.classList.contains('open')) return;
    modal.classList.remove('open');
    State.liveNodesSearchQuery = '';
    const searchInput = document.getElementById('liveNodesSearchInput');
    const searchClearBtn = document.getElementById('liveNodesSearchClearBtn');
    if (searchInput) searchInput.value = '';
    if (searchClearBtn) searchClearBtn.style.display = 'none';
  }

  let serverStatusInFlight = null;
  let isDraggingLiveNode = false;

  function setupLiveNodesModal() {
    const editLiveNodesBtn = document.getElementById('editLiveNodesBtn');
    const modal = document.getElementById('liveNodesModal');
    const closeBtn = document.getElementById('closeLiveNodesModalBtn');
    const searchInput = document.getElementById('liveNodesSearchInput');
    const searchClearBtn = document.getElementById('liveNodesSearchClearBtn');
    const showAllBtn = document.getElementById('liveNodesShowAllBtn');
    const hideAllBtn = document.getElementById('liveNodesHideAllBtn');
    const deprecateUncheckedBtn = document.getElementById('liveNodesDeprecateUncheckedBtn');
    const pruneBanner = document.getElementById('liveNodesPruneBanner');
    const container = document.getElementById('liveNodesListContainer');

    if (editLiveNodesBtn) {
      editLiveNodesBtn.addEventListener('click', openLiveNodesModal);
    }
    if (closeBtn) {
      closeBtn.addEventListener('click', closeLiveNodesModal);
    }
    if (modal) {
      modal.addEventListener('mousedown', (e) => {
        if (e.target === modal) closeLiveNodesModal();
      });
    }

    document.addEventListener('keydown', (e) => {
      if (e.key !== 'Escape' || !modal || !modal.classList.contains('open')) return;
      if (State.liveNodesSearchQuery) {
        State.liveNodesSearchQuery = '';
        if (searchInput) searchInput.value = '';
        if (searchClearBtn) searchClearBtn.style.display = 'none';
        rebuildLiveNodesEditList();
      } else {
        closeLiveNodesModal();
      }
    });

    if (searchInput) {
      searchInput.addEventListener('input', (e) => {
        State.liveNodesSearchQuery = e.target.value || '';
        if (searchClearBtn) {
          searchClearBtn.style.display = State.liveNodesSearchQuery ? 'inline-block' : 'none';
        }
        rebuildLiveNodesEditList();
      });
    }

    if (searchClearBtn) {
      searchClearBtn.addEventListener('click', () => {
        State.liveNodesSearchQuery = '';
        if (searchInput) {
          searchInput.value = '';
          searchInput.focus();
        }
        searchClearBtn.style.display = 'none';
        rebuildLiveNodesEditList();
      });
    }

    if (showAllBtn) {
      showAllBtn.addEventListener('click', () => {
        State.liveNodesConfig = TelemetryLiveNodes.setAllActiveVisibility(State.liveNodesConfig, getLiveOnlineNamesForActions(), true);
        commitLiveNodesMutation();
      });
    }

    if (hideAllBtn) {
      hideAllBtn.addEventListener('click', () => {
        State.liveNodesConfig = TelemetryLiveNodes.setAllActiveVisibility(State.liveNodesConfig, getLiveOnlineNamesForActions(), false);
        commitLiveNodesMutation();
      });
    }

    if (deprecateUncheckedBtn) {
      deprecateUncheckedBtn.addEventListener('click', () => {
        const res = TelemetryLiveNodes.deprecateUnchecked(State.liveNodesConfig, getLiveOnlineNamesForActions());
        if (res.count > 0) {
          State.liveNodesConfig = res.config;
          commitLiveNodesMutation();
        }
      });
    }

    if (pruneBanner) {
      pruneBanner.addEventListener('click', (e) => {
        if (e.target.closest('#dismissPruneBannerBtn')) {
          State.lastAutoPrunedNames = [];
          pruneBanner.style.display = 'none';
        }
      });
    }

    if (!container) return;

    // Single delegated event handlers for the modal list (zero per-render listener churn)
    container.addEventListener('change', (e) => {
      if (!e.target.matches('input[type="checkbox"]')) return;
      const row = e.target.closest('.active-node-row');
      if (!row) return;
      State.liveNodesConfig = TelemetryLiveNodes.setNodeVisibility(State.liveNodesConfig, row.dataset.modelName, e.target.checked);
      commitLiveNodesMutation();
    });

    container.addEventListener('click', (e) => {
      if (e.target.closest('#purgeOfflineNodesBtn')) {
        const onlineNames = getLiveOnlineNamesForActions();
        if (onlineNames === null) return;
        const res = TelemetryLiveNodes.purgeOfflineNodes(State.liveNodesConfig, onlineNames);
        if (res.count > 0) {
          State.liveNodesConfig = res.config;
          commitLiveNodesMutation();
        }
        return;
      }

      const btn = e.target.closest('button');
      if (!btn) return;
      const row = btn.closest('[data-model-name]');
      if (!row) return;
      const modelName = row.dataset.modelName;

      if (btn.classList.contains('btn-top') || btn.classList.contains('btn-up') || btn.classList.contains('btn-down')) {
        const dir = btn.classList.contains('btn-top') ? 'top' : (btn.classList.contains('btn-up') ? 'up' : 'down');
        const btnClass = btn.classList.contains('btn-top') ? 'btn-top' : (btn.classList.contains('btn-up') ? 'btn-up' : 'btn-down');
        State.liveNodesConfig = TelemetryLiveNodes.moveActiveNode(State.liveNodesConfig, modelName, dir, getLiveOnlineNamesForActions());
        commitLiveNodesMutation({ modelName, btnClass });
      } else if (btn.classList.contains('btn-deprecate')) {
        State.liveNodesConfig = TelemetryLiveNodes.deprecateNode(State.liveNodesConfig, modelName);
        commitLiveNodesMutation();
      } else if (btn.classList.contains('btn-restore-node')) {
        State.liveNodesConfig = TelemetryLiveNodes.restoreNode(State.liveNodesConfig, modelName);
        commitLiveNodesMutation();
      } else if (btn.classList.contains('btn-remove-node')) {
        State.liveNodesConfig = TelemetryLiveNodes.removeNode(State.liveNodesConfig, modelName);
        commitLiveNodesMutation();
      }
    });

    container.addEventListener('toggle', (e) => {
      if (e.target && e.target.id === 'liveNodesArchivedDrawer' && !State.liveNodesSearchQuery.trim()) {
        State.liveNodesArchivedOpen = e.target.open;
      }
    }, true);

    let draggedModelName = null;
    const clearDragIndicators = () => {
      container.querySelectorAll('.active-node-row').forEach(r => r.classList.remove('drag-over-top', 'drag-over-bottom'));
    };

    container.addEventListener('dragstart', (e) => {
      const row = e.target.closest('.active-node-row');
      if (!row || State.liveNodesSearchQuery.trim() || e.target.closest('button, input')) {
        e.preventDefault();
        return;
      }
      isDraggingLiveNode = true;
      draggedModelName = row.dataset.modelName;
      row.classList.add('dragging');
      if (e.dataTransfer) {
        e.dataTransfer.effectAllowed = 'move';
        e.dataTransfer.setData('text/plain', draggedModelName);
      }
    });

    container.addEventListener('dragover', (e) => {
      const row = e.target.closest('.active-node-row');
      if (!row || !draggedModelName || draggedModelName === row.dataset.modelName) return;
      e.preventDefault();
      const rect = row.getBoundingClientRect();
      const placeAfter = e.clientY > (rect.top + rect.height / 2);
      clearDragIndicators();
      row.classList.add(placeAfter ? 'drag-over-bottom' : 'drag-over-top');
    });

    container.addEventListener('dragleave', (e) => {
      const row = e.target.closest('.active-node-row');
      if (!row || (e.relatedTarget && row.contains(e.relatedTarget))) return;
      row.classList.remove('drag-over-top', 'drag-over-bottom');
    });

    container.addEventListener('drop', (e) => {
      const row = e.target.closest('.active-node-row');
      if (!row) return;
      e.preventDefault();
      const targetName = row.dataset.modelName;
      const rect = row.getBoundingClientRect();
      const placeAfter = e.clientY > (rect.top + rect.height / 2);
      const sourceName = draggedModelName || (e.dataTransfer && e.dataTransfer.getData('text/plain'));
      clearDragIndicators();
      draggedModelName = null;
      isDraggingLiveNode = false;
      if (sourceName && sourceName !== targetName) {
        State.liveNodesConfig = TelemetryLiveNodes.reorderActiveNode(State.liveNodesConfig, sourceName, targetName, placeAfter);
        commitLiveNodesMutation();
      }
    });

    container.addEventListener('dragend', () => {
      container.querySelectorAll('.active-node-row').forEach(r => r.classList.remove('dragging'));
      clearDragIndicators();
      draggedModelName = null;
      isDraggingLiveNode = false;
    });
  }

  /**
   * Gather inputs and query local cache / API with seamless Delta Sync
   */
  async function refresh(forceFetch = false) {
    // If a quick range button is selected, update date range dynamically based on current time
    const activeRangeBtn = document.querySelector('[data-range].active');
    if (activeRangeBtn) {
      const range = activeRangeBtn.dataset.range;
      const now = new Date();
      let fromDateVal = null;
      if (range === '1h') fromDateVal = new Date(now.getTime() - 3600000);
      else if (range === '6h') fromDateVal = new Date(now.getTime() - 6 * 3600000);
      else if (range === '24h') fromDateVal = new Date(now.getTime() - 24 * 3600000);
      else if (range === '7d') fromDateVal = new Date(now.getTime() - 7 * 86400000);

      if (State.datePickerInstance && fromDateVal) {
        State.datePickerInstance.setDate([fromDateVal, now], false);
      }
    }

    const dateRange = getSelectedDateRange();
    const fromVal = dateRange.from ? new Date(dateRange.from).toISOString() : '';
    const toVal = dateRange.to ? new Date(dateRange.to).toISOString() : '';

    if (State.eInfraEnabled) {
      loadServerStatus();
    }

    await fetchTelemetryDelta(fromVal, toVal, false, forceFetch);
  }

  /**
   * Delta-Sync Engine: Resilient fetcher with fallback and offline-first guarantees.
   */
  async function fetchTelemetryDelta(fromVal, toVal, isBackground = false, forceFetch = false) {
    if (State.activeAbortController) {
      State.activeAbortController.abort();
    }
    
    const controller = new AbortController();
    State.activeAbortController = controller;
    const signal = controller.signal;

    if (!isBackground) {
      showLoadingOverlays();
    }

    try {
      if (typeof TelemetryStore === 'undefined') {
        // Direct query if IndexedDB is unavailable
        const data = await TelemetryAPI.query({ from: fromVal, to: toVal, limit: 50000 }, { signal });
        mergeServerAvailableRoutes(data.available_routes);
        State.currentData = data;
        renderTelemetry(data);
        return;
      }

      const watermarks = await TelemetryStore.getWatermarks();

      if (forceFetch || watermarks.count === 0) {
        // Cold fetch for complete dataset into data lake
        const filters = {
          from: '',
          to: '',
          limit: 500000
        };
        try {
          const data = await TelemetryAPI.queryBulk(filters, { signal });
          if (data.calls && data.calls.length > 0) {
            await TelemetryStore.putBatch(data.calls);
          }
          if (data.db_fingerprint) {
            await TelemetryStore.setMeta('db_fingerprint', data.db_fingerprint);
          }
          if (data.available_models && data.available_models.length > 0) {
            State.allAvailableModels = data.available_models;
            if (State.modelDropdownInstance && State.modelDropdownInstance.updateModels) {
              State.modelDropdownInstance.updateModels(State.allAvailableModels);
            }
          }
          if (data.available_types && data.available_types.length > 0) {
            State.allAvailableTypes = data.available_types;
          }
          mergeServerAvailableRoutes(data.available_routes);
        } catch (bulkErr) {
          console.warn('[TelemetryStore] Bulk query failed, trying standard query fallback:', bulkErr);
          const fallbackData = await TelemetryAPI.query({ from: fromVal, to: toVal, limit: 10000 }, { signal });
          if (fallbackData.calls && fallbackData.calls.length > 0) {
            await TelemetryStore.putBatch(fallbackData.calls);
          }
          mergeServerAvailableRoutes(fallbackData.available_routes);
        }
      } else {
        // 1. Delta Tail Sync: Always fetch newly logged calls since watermarks.maxId
        if (watermarks.maxId > 0) {
          try {
            const tailData = await TelemetryAPI.queryBulk({ since_id: watermarks.maxId, limit: 50000 }, { signal });
            if (await resetCacheOnFingerprintMismatch(tailData.db_fingerprint)) {
              return await fetchTelemetryDelta(fromVal, toVal, isBackground, true);
            }
            if (tailData.calls && tailData.calls.length > 0) {
              await TelemetryStore.putBatch(tailData.calls);
            }
            if (tailData.db_fingerprint) {
              await TelemetryStore.setMeta('db_fingerprint', tailData.db_fingerprint);
            }
            if (tailData.available_models && tailData.available_models.length > 0) {
              State.allAvailableModels = tailData.available_models;
              if (State.modelDropdownInstance && State.modelDropdownInstance.updateModels) {
                State.modelDropdownInstance.updateModels(State.allAvailableModels);
              }
            }
            if (tailData.available_types && tailData.available_types.length > 0) {
              State.allAvailableTypes = tailData.available_types;
            }
            mergeServerAvailableRoutes(tailData.available_routes);
          } catch (e) {
            if (e.name === 'AbortError') throw e;
            console.warn('[TelemetryStore] Delta tail sync deferred:', e);
          }
        }

        // 2. Delta Gap Sync: Fetch missing older historical window if fromVal is earlier than cached earliestTs
        if (fromVal && (!watermarks.earliestTs || fromVal < watermarks.earliestTs)) {
          const histFilters = {
            from: fromVal,
            to: watermarks.earliestTs,
            limit: 500000
          };
          try {
            const histData = await TelemetryAPI.queryBulk(histFilters, { signal });
            if (await resetCacheOnFingerprintMismatch(histData.db_fingerprint)) {
              return await fetchTelemetryDelta(fromVal, toVal, isBackground, true);
            }
            if (histData.calls && histData.calls.length > 0) {
              await TelemetryStore.putBatch(histData.calls);
            }
            if (histData.db_fingerprint) {
              await TelemetryStore.setMeta('db_fingerprint', histData.db_fingerprint);
            }
            mergeServerAvailableRoutes(histData.available_routes);
          } catch (e) {
            if (e.name === 'AbortError') throw e;
            console.warn('[TelemetryStore] Historical gap sync deferred:', e);
          }
        }
      }

      // Query the complete updated range from IndexedDB
      const finalCalls = await TelemetryStore.getRange(fromVal, toVal);

      const finalDataResponse = {
        calls: finalCalls,
        available_models: State.allAvailableModels || [],
        available_types: State.allAvailableTypes || [],
        available_routes: State.allAvailableRoutes || []
      };

      State.currentData = finalDataResponse;
      renderTelemetry(finalDataResponse);
      updateCacheStatsUI();
    } catch (e) {
      if (e.name === 'AbortError') {
        console.log('Query delta fetch aborted.');
        return;
      }
      console.error('Delta sync failed:', e);

      // Attempt recovery from existing cached records before showing error state
      if (typeof TelemetryStore !== 'undefined') {
        try {
          const fallbackCached = await TelemetryStore.getRange(fromVal, toVal);
          if (fallbackCached && fallbackCached.length > 0) {
            const recoveryPayload = {
              calls: fallbackCached,
              available_models: State.allAvailableModels || [],
              available_types: State.allAvailableTypes || [],
              available_routes: State.allAvailableRoutes || []
            };
            State.currentData = recoveryPayload;
            renderTelemetry(recoveryPayload);
            updateCacheStatsUI();
            return;
          }
        } catch (dbErr) {
          console.warn('Fallback cache read failed:', dbErr);
        }
      }

      if (!isBackground) {
        showErrorState(e);
      }
    } finally {
      if (State.activeAbortController === controller) {
        State.activeAbortController = null;
      }
    }
  }

  /**
   * Live tail sync poller (runs periodically when live updates are enabled)
   */
  async function syncLiveTail() {
    if (document.hidden) return;
    if (!State.liveUpdatesEnabled) return;
    if (State.isLiveTailLoading) return;
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;
    State.isLiveTailLoading = true;

    try {
      if (State.eInfraEnabled) {
        loadServerStatus();
      }
      if (typeof TelemetryStore === 'undefined') {
        await refresh(false);
        return;
      }
      const watermarks = await TelemetryStore.getWatermarks();
      if (watermarks.count === 0) {
        // If cache is empty, trigger standard refresh
        await refresh(false);
        return;
      }

      if (watermarks.maxId > 0) {
        const tailData = await TelemetryAPI.queryBulk({ since_id: watermarks.maxId, limit: 50000 }, { isBackground: true });
        if (await resetCacheOnFingerprintMismatch(tailData.db_fingerprint)) {
          await refresh(true);
          return;
        }
        if (tailData.db_fingerprint) {
          await TelemetryStore.setMeta('db_fingerprint', tailData.db_fingerprint);
        }
        if (tailData.calls && tailData.calls.length > 0) {
          await TelemetryStore.putBatch(tailData.calls);
          if (tailData.available_models && tailData.available_models.length > 0) {
            State.allAvailableModels = tailData.available_models;
            if (State.modelDropdownInstance && State.modelDropdownInstance.updateModels) {
              State.modelDropdownInstance.updateModels(State.allAvailableModels);
            }
          }
          if (tailData.available_types && tailData.available_types.length > 0) {
            State.allAvailableTypes = tailData.available_types;
          }
          mergeServerAvailableRoutes(tailData.available_routes);
          const dateRange = getSelectedDateRange();
          const fromVal = dateRange.from ? new Date(dateRange.from).toISOString() : '';
          const toVal = dateRange.to ? new Date(dateRange.to).toISOString() : '';
          const updatedCalls = await TelemetryStore.getRange(fromVal, toVal);
          const updatedPayload = {
            calls: updatedCalls,
            available_models: State.allAvailableModels || [],
            available_types: State.allAvailableTypes || [],
            available_routes: State.allAvailableRoutes || []
          };
          State.currentData = updatedPayload;
          renderTelemetry(updatedPayload);
          updateCacheStatsUI();
        }
      }
    } catch (e) {
      if (!e.isThrottled) {
        console.warn('[TelemetryStore] Live tail sync deferred:', e);
      }
    } finally {
      State.isLiveTailLoading = false;
    }
  }

  async function fetchAndSyncServerStatus() {
    if (serverStatusInFlight) return serverStatusInFlight;
    State.isServerStatusLoading = true;
    serverStatusInFlight = (async () => {
      try {
        const data = await TelemetryAPI.getServerStatus();
        reconcileLiveNodesWithServer(data);
        if (State.eInfraEnabled) {
          UI.renderServerStatus(data, State.liveNodesConfig);
        }
        const modal = document.getElementById('liveNodesModal');
        if (modal && modal.classList.contains('open') && !isDraggingLiveNode) {
          rebuildLiveNodesEditList();
        }
        return data;
      } finally {
        State.isServerStatusLoading = false;
        serverStatusInFlight = null;
      }
    })();
    return serverStatusInFlight;
  }

  /**
   * Live Server Status Node fetcher
   */
  async function loadServerStatus() {
    if (document.hidden) return;
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;

    if (!State.eInfraEnabled) {
      const el = document.getElementById('serverStatus');
      if (el) {
        el.innerHTML = `
          <div class="loading-overlay" style="position: static; padding: 20px; text-align: center; color: var(--text-dim); background: transparent; display: flex;">
            <span>e-INFRA live sync disabled. Toggle 'Sync' on to monitor nodes.</span>
          </div>
        `;
      }
      return;
    }

    try {
      await fetchAndSyncServerStatus();
    } catch (e) {
      if (!e.isThrottled) {
        console.error('Failed to load server status node data', e);
        const el = document.getElementById('serverStatus');
        if (el) el.innerHTML = `<div class="tag tag-error" style="padding:10px;">Failed to query server status node: ${UI.escapeHtml(e.message)}</div>`;
      }
    }
  }

  /**
   * Proxy cross-check database comparisons fetcher
   */
  async function loadCrossCheck() {
    if (document.hidden) return;
    if (State.isCrossCheckLoading) {
      State.crossCheckPending = true;
      return;
    }
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;

    State.isCrossCheckLoading = true;
    try {
      const dateRange = getSelectedDateRange();
      const fromVal = dateRange.from ? new Date(dateRange.from).toISOString() : '';
      const toVal = dateRange.to ? new Date(dateRange.to).toISOString() : '';
      const selectedModels = State.modelDropdownInstance ? State.modelDropdownInstance.getSelectedModels() : [];
      const selectedRoutes = State.routeDropdownInstance ? State.routeDropdownInstance.getActiveFilterRoutes() : [];
      
      const filters = {
        from: fromVal,
        to: toVal,
        models: selectedModels,
        routes: selectedRoutes,
        errors_only: State.currentErrorsFilter,
        limit: 1
      };
      
      const data = await TelemetryAPI.query(filters, { isBackground: true });
      if (data.proxy_stats !== undefined) {
      UI.renderCrossCheck(data);
    }
    } catch (e) {
      if (!e.isThrottled) {
        console.error('Failed to load cross check statistics', e);
      }
    } finally {
      State.isCrossCheckLoading = false;
      if (State.crossCheckPending) {
        State.crossCheckPending = false;
        loadCrossCheck();
      }
    }
  }

  function updateDbMaintenanceCard(data) {
    if (!data) return;
    const dbPathEl = document.getElementById('proxyDbPathVal');
    const dbSizeEl = document.getElementById('proxyDbSizeVal');
    const dbBackupEl = document.getElementById('proxyDbBackupVal');
    const dbCompEl = document.getElementById('proxyDbCompactionVal');
    if (dbPathEl && data.db_path) dbPathEl.textContent = data.db_path;
    if (dbSizeEl && data.db_size_mb !== undefined) {
      dbSizeEl.textContent = data.db_exists ? `${data.db_size_mb} MB` : 'Not Found';
    }
    if (dbBackupEl) {
      dbBackupEl.textContent = data.db_backup_exists
        ? `${data.db_backup_size_mb} MB (Saved)`
        : 'Auto-created on compress';
    }
    if (dbCompEl) {
      dbCompEl.textContent = data.last_compaction_ts ? UI.formatShortDate(data.last_compaction_ts) : 'Never';
    }
  }

  /**
   * Database details and status
   */
  async function loadHealth() {
    if (document.hidden) return;
    if (State.isHealthLoading) return;
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;

    State.isHealthLoading = true;
    try {
      const data = await TelemetryAPI.getHealth();
      State.healthData = data;
      if (UI.renderHealth) UI.renderHealth(data);
      updateDbMaintenanceCard(data);

      await syncDbFingerprint(data.db_fingerprint);
    } catch (e) {
      if (!e.isThrottled) {
        console.error('Database health check failed', e);
      }
    } finally {
      State.isHealthLoading = false;
    }
  }

  async function resetCacheOnFingerprintMismatch(serverFp) {
    if (!serverFp || typeof TelemetryStore === 'undefined') return false;
    const storedFp = await TelemetryStore.getMeta('db_fingerprint');
    if (storedFp && storedFp !== serverFp) {
      console.log('[TelemetryStore] Server database fingerprint changed. Invalidating stale browser cache.');
      await TelemetryStore.clearAll();
      await TelemetryStore.setMeta('db_fingerprint', serverFp);
      return true;
    }
    if (!storedFp) {
      await TelemetryStore.setMeta('db_fingerprint', serverFp);
    }
    return false;
  }

  async function syncDbFingerprint(serverFp) {
    if (!serverFp || typeof TelemetryStore === 'undefined') return;
    try {
      const reset = await resetCacheOnFingerprintMismatch(serverFp);
      if (reset) {
        await refresh(true);
      }
      updateCacheStatsUI();
    } catch (e) {
      console.warn('Failed to sync DB fingerprint:', e);
    }
  }

  // Upstream Target LocalStorage Cache (stores only what the user has actually used)
  const UPSTREAM_HISTORY_KEY = 'llm_proxy_user_upstream_history';

  function escapeHtml(str) {
    if (str === null || str === undefined) return '';
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#039;');
  }

  function normalizeUpstreamUrl(url) {
    if (!url || typeof url !== 'string') return '';
    return url.trim().replace(/\/+$/, '');
  }

  function getUpstreamHistory() {
    try {
      const stored = localStorage.getItem(UPSTREAM_HISTORY_KEY);
      if (stored) {
        const parsed = JSON.parse(stored);
        if (Array.isArray(parsed)) {
          const unique = [];
          parsed.forEach(item => {
            const norm = normalizeUpstreamUrl(item);
            if (norm && !unique.includes(norm)) {
              unique.push(norm);
            }
          });
          return unique;
        }
      }
    } catch (e) {
      console.warn('Failed to parse upstream history from localStorage', e);
    }
    return [];
  }

  function saveUpstreamToHistory(url) {
    const normalized = normalizeUpstreamUrl(url);
    if (!normalized) return;
    try {
      const current = getUpstreamHistory();
      // If already at the top of the history list, avoid redundant write and render
      if (current.length > 0 && current[0] === normalized) {
        return;
      }
      const filtered = current.filter(item => item !== normalized);
      filtered.unshift(normalized);
      const limited = filtered.slice(0, 30);
      localStorage.setItem(UPSTREAM_HISTORY_KEY, JSON.stringify(limited));
      renderUpstreamHistoryOptions();
    } catch (e) {
      console.warn('Failed to save upstream history to localStorage', e);
    }
  }

  function renderUpstreamHistoryOptions() {
    const list = getUpstreamHistory();
    const datalist = document.getElementById('proxyUpstreamDatalist');
    const select = document.getElementById('proxyUpstreamQuickSelect');
    const countEl = document.getElementById('proxyUpstreamHistoryCount');
    
    if (datalist) {
      datalist.innerHTML = list.map(u => `<option value="${escapeHtml(u)}"></option>`).join('');
    }
    
    if (select) {
      if (list.length === 0) {
        select.innerHTML = '<option value="" disabled selected>No History</option>';
      } else {
        select.innerHTML = `<option value="" disabled selected>Previous Targets (${list.length})</option>` +
          list.map(u => `<option value="${escapeHtml(u)}">${escapeHtml(u)}</option>`).join('');
      }
    }

    if (countEl) {
      countEl.textContent = list.length === 1 ? '1 previous target' : `${list.length} previous targets`;
    }
  }

  function resolveRawTokenLimit(...candidates) {
    for (const cand of candidates) {
      if (cand !== null && cand !== undefined && cand !== '') {
        const num = Number(cand);
        if (Number.isFinite(num) && num >= 0) {
          return Math.round(num);
        }
      }
    }
    return 480000000;
  }

  function formatTokenLimitToMillion(tokenLimit) {
    if (tokenLimit === null || tokenLimit === undefined || isNaN(tokenLimit)) return '480';
    const num = Number(tokenLimit);
    if (num <= 0) return '0';
    // If it's a raw token count (e.g. 480000000), convert to millions (480)
    const valInM = num >= 1000 ? num / 1_000_000 : num;
    return Number(valInM.toFixed(4)).toString();
  }

  function parseTokenLimitFromInput(val) {
    if (val === null || val === undefined || String(val).trim() === '') return 480000000;
    const num = parseFloat(String(val).trim().replace(/,/g, ''));
    if (isNaN(num) || num < 0) return 480000000;
    // Input is in Millions (e.g. 480 -> 480,000,000)
    return Math.round(num * 1_000_000);
  }

  function isProxyConfigDirty() {
    if (!State.userEditingConfig) return false;
    if (!State.runningProxyConfig) return false;
    const portInput = document.getElementById('proxyConfigPort');
    const hostInput = document.getElementById('proxyConfigHost');
    const tokenLimitInput = document.getElementById('proxyConfigTokenLimit');
    const upstreamInput = document.getElementById('proxyConfigUpstream');
    
    if (!portInput || !hostInput || !tokenLimitInput || !upstreamInput) return false;
    if (!upstreamInput.value) return false;

    const currPort = parseInt(portInput.value, 10);
    const currHost = hostInput.value.trim();
    const currTokenLimit = parseTokenLimitFromInput(tokenLimitInput.value);
    const currUpstream = normalizeUpstreamUrl(upstreamInput.value);
    
    const configuredUpstream = State.routesConfig?.default_route?.upstream_url ? normalizeUpstreamUrl(State.routesConfig.default_route.upstream_url) : '';
    const runningUpstream = normalizeUpstreamUrl(State.runningProxyConfig.upstream);
    const baseUpstream = configuredUpstream || runningUpstream;

    const runningPort = parseInt(State.runningProxyConfig.port || 9090, 10);
    const runningHost = String(State.runningProxyConfig.host || '0.0.0.0').trim();
    const runningTokenLimit = resolveRawTokenLimit(State.runningProxyConfig.token_limit);

    return currPort !== runningPort ||
           currHost !== runningHost ||
           currTokenLimit !== runningTokenLimit ||
           (baseUpstream && currUpstream !== baseUpstream);
  }

  function updateProxyConfigDirtyState() {
    const isDirty = isProxyConfigDirty();
    const noticeEl = document.getElementById('proxyConfigStatusNotice');
    const restartBtn = document.getElementById('proxyRestartBtn');
    const resetBtn = document.getElementById('proxyResetConfigBtn');

    if (noticeEl) {
      noticeEl.style.display = isDirty ? 'inline-flex' : 'none';
    }
    if (restartBtn) {
      if (isDirty) {
        restartBtn.classList.add('pending-restart');
      } else {
        restartBtn.classList.remove('pending-restart');
      }
    }
    if (resetBtn) {
      resetBtn.style.display = isDirty ? 'inline-flex' : 'none';
    }
  }

  function resetProxyConfigInputs() {
    State.userEditingConfig = false;
    if (!State.runningProxyConfig) return;
    const portInput = document.getElementById('proxyConfigPort');
    const hostInput = document.getElementById('proxyConfigHost');
    const tokenLimitInput = document.getElementById('proxyConfigTokenLimit');
    const upstreamInput = document.getElementById('proxyConfigUpstream');

    const defUpstream = State.routesConfig?.default_route?.upstream_url || State.runningProxyConfig.upstream || 'https://openrouter.ai/api/v1';

    if (portInput) portInput.value = State.runningProxyConfig.port || 9090;
    if (hostInput) hostInput.value = State.runningProxyConfig.host || '0.0.0.0';
    if (tokenLimitInput) tokenLimitInput.value = formatTokenLimitToMillion(State.runningProxyConfig.token_limit ?? 480000000);
    if (upstreamInput) upstreamInput.value = defUpstream;

    updateProxyConfigDirtyState();
  }

  /**
   * Load unified Control Panel bundle (proxy status, health, routes, logs, raw log status in 1 request)
   */
  async function loadControlPanelBundle(forceLogs = false) {
    if (document.hidden) return;
    if (State.isControlPanelBundleLoading) return;
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;
    State.isControlPanelBundleLoading = true;

    try {
      const port = State.runningProxyConfig ? State.runningProxyConfig.port : null;
      const linesSelect = document.getElementById('proxyLogLinesSelect');
      const lines = linesSelect ? parseInt(linesSelect.value, 10) : 150;
      const includeLogs = forceLogs || Boolean(State.proxyStatus?.running);

      const bundle = await TelemetryAPI.getControlPanelBundle(port, lines, { includeLogs });

      // 1. Process Routes first if present in bundle to establish configured default upstream
      if (bundle && bundle.routes) {
        State.routesConfig = bundle.routes;
        if (State.routeDropdownInstance) {
          syncRouteDropdown(State.currentData ? State.currentData.calls : []);
        }
      }

      // 2. Process Proxy Status
      if (bundle && bundle.proxy_status) {
        const data = bundle.proxy_status;
        State.proxyStatus = data;
        const activePort = data.port || 9090;
        const activeHost = data.host || '0.0.0.0';
        const activeTokenLimit = resolveRawTokenLimit(
          data.token_limit,
          data.token_budget?.daily_limit,
          data.health?.token_budget?.daily_limit
        );
        
        const routesDefUpstream = State.routesConfig?.default_route?.upstream_url;
        const activeUpstream = routesDefUpstream || data.upstream || (data.health && data.health.upstream) || (State.runningProxyConfig ? State.runningProxyConfig.upstream : 'https://openrouter.ai/api/v1');

        State.runningProxyConfig = {
          port: activePort,
          host: activeHost,
          token_limit: activeTokenLimit,
          upstream: activeUpstream
        };

        if (activeUpstream) {
          saveUpstreamToHistory(activeUpstream);
        }

        if (!State.userEditingConfig) {
          const portInput = document.getElementById('proxyConfigPort');
          const hostInput = document.getElementById('proxyConfigHost');
          const tokenLimitInput = document.getElementById('proxyConfigTokenLimit');
          const upstreamInput = document.getElementById('proxyConfigUpstream');
          if (portInput && document.activeElement !== portInput) portInput.value = activePort;
          if (hostInput && document.activeElement !== hostInput) hostInput.value = activeHost;
          if (tokenLimitInput && document.activeElement !== tokenLimitInput) {
            tokenLimitInput.value = formatTokenLimitToMillion(activeTokenLimit);
          }
          if (upstreamInput && document.activeElement !== upstreamInput) upstreamInput.value = activeUpstream;
        }

        UI.renderProxyStatus(data);
        updateProxyConfigDirtyState();
      }

      // 3. Process Health
      if (bundle && bundle.health) {
        State.healthData = bundle.health;
        if (UI.renderHealth) UI.renderHealth(bundle.health);
        updateDbMaintenanceCard(bundle.health);
        await syncDbFingerprint(bundle.health.db_fingerprint);
      }

      // 4. Render Routes UI
      if (bundle && bundle.routes) {
        renderRoutesUI();
      }
      if (bundle && bundle.proxy_auth) {
        renderProxyAuthStatus(bundle.proxy_auth);
      }

      // 5. Process Raw Log Status
      if (bundle && bundle.raw_log_status) {
        UI.renderRawLogStatus(bundle.raw_log_status);
      }

      // 6. Process Logs
      if (bundle && bundle.proxy_logs) {
        const autoScrollChk = document.getElementById('proxyLogAutoScroll');
        const autoScroll = autoScrollChk ? autoScrollChk.checked : true;
        UI.renderProxyLogs(bundle.proxy_logs, autoScroll);
      }
    } catch (e) {
      if (!e.isThrottled) {
        console.warn('Failed to load control panel bundle', e);
      }
    } finally {
      State.isControlPanelBundleLoading = false;
    }
  }

  /**
   * Load live Proxy Gateway Status
   */
  async function loadProxyStatus() {
    // If the browser tab or window is hidden / not visible, completely skip network requests
    if (document.hidden) return;
    if (State.isProxyStatusLoading) return;
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;
    State.isProxyStatusLoading = true;

    try {
      const port = State.runningProxyConfig ? State.runningProxyConfig.port : null;
      const data = await TelemetryAPI.getProxyStatus(port);
      State.proxyStatus = data;

      const activePort = data.port || 9090;
      const activeHost = data.host || '0.0.0.0';
      const activeTokenLimit = resolveRawTokenLimit(
        data.token_limit,
        data.token_budget?.daily_limit,
        data.health?.token_budget?.daily_limit
      );
      
      const routesDefUpstream = State.routesConfig?.default_route?.upstream_url;
      const activeUpstream = routesDefUpstream || data.upstream || (data.health && data.health.upstream) || (State.runningProxyConfig ? State.runningProxyConfig.upstream : 'https://openrouter.ai/api/v1');

      State.runningProxyConfig = {
        port: activePort,
        host: activeHost,
        token_limit: activeTokenLimit,
        upstream: activeUpstream
      };

      if (activeUpstream) {
        saveUpstreamToHistory(activeUpstream);
      }

      // Only synchronize input values if user is NOT currently editing/dirty
      if (!State.userEditingConfig) {
        const portInput = document.getElementById('proxyConfigPort');
        const hostInput = document.getElementById('proxyConfigHost');
        const tokenLimitInput = document.getElementById('proxyConfigTokenLimit');
        const upstreamInput = document.getElementById('proxyConfigUpstream');
        if (portInput && document.activeElement !== portInput) portInput.value = activePort;
        if (hostInput && document.activeElement !== hostInput) hostInput.value = activeHost;
        if (tokenLimitInput && document.activeElement !== tokenLimitInput) {
          tokenLimitInput.value = formatTokenLimitToMillion(activeTokenLimit);
        }
        if (upstreamInput && document.activeElement !== upstreamInput) upstreamInput.value = activeUpstream;
      }

      UI.renderProxyStatus(data);
      updateProxyConfigDirtyState();
    } catch (e) {
      if (!e.isThrottled) {
        console.warn('Failed to load proxy status', e);
      }
    } finally {
      State.isProxyStatusLoading = false;
    }
  }

  /**
   * Load live Proxy Execution Logs
   */
  async function loadProxyLogs() {
    if (document.hidden) return;
    if (State.isProxyLogsLoading) return;
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;

    State.isProxyLogsLoading = true;
    try {
      const linesSelect = document.getElementById('proxyLogLinesSelect');
      const lines = linesSelect ? parseInt(linesSelect.value, 10) : 200;
      const autoScrollChk = document.getElementById('proxyLogAutoScroll');
      const autoScroll = autoScrollChk ? autoScrollChk.checked : true;
      const data = await TelemetryAPI.getProxyLogs(lines);
      UI.renderProxyLogs(data, autoScroll);
    } catch (e) {
      if (!e.isThrottled) {
        console.warn('Failed to load proxy logs', e);
      }
    } finally {
      State.isProxyLogsLoading = false;
    }
  }

  // ── Dynamic Model Router & Upstream Key Manager ─────────────────────────
  async function loadProxyRoutes() {
    if (document.hidden) return;
    if (State.isRoutesLoading) return;
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;

    State.isRoutesLoading = true;
    try {
      const config = await TelemetryAPI.getProxyRoutes();
      if (config && typeof config === 'object') {
        State.routesConfig = config;
        if (State.routeDropdownInstance) {
          syncRouteDropdown(State.currentData ? State.currentData.calls : []);
        }
        renderRoutesUI();
      }
    } catch (e) {
      if (!e.isThrottled) {
        console.warn('Failed to load proxy routes:', e);
      }
    } finally {
      State.isRoutesLoading = false;
    }
  }

  function renderRoutesUI() {
    if (!State.routesConfig) return;
    try {
      const defRoute = State.routesConfig.default_route || {};
      const routes = State.routesConfig.routes || [];
      const defMaxConcInput = document.getElementById('defaultRouterMaxConcurrent');
      const upstreamInput = document.getElementById('proxyConfigUpstream');

      if (defMaxConcInput && document.activeElement !== defMaxConcInput && !State.userEditingConfig) {
        defMaxConcInput.value = defRoute.max_concurrent ?? 4;
      }
      if (defRoute.upstream_url && upstreamInput && document.activeElement !== upstreamInput && !State.userEditingConfig) {
        upstreamInput.value = defRoute.upstream_url;
        if (State.runningProxyConfig) {
          State.runningProxyConfig.upstream = defRoute.upstream_url;
        }
      }

      // Strategy dropdown sync
      const stratSelect = document.getElementById('routesRoutingStrategy');
      if (stratSelect && State.routesConfig) {
        stratSelect.value = State.routesConfig.routing_strategy || 'priority';
      }

      // Active routes count badge
      const activeBadge = document.getElementById('activeRoutesCountBadge');
      const isDefEnabled = defRoute.enabled !== false;
      const customActiveCount = routes.filter(r => r.enabled).length;
      const totalActive = customActiveCount + (isDefEnabled ? 1 : 0);
      const totalRules = routes.length + 1;
      if (activeBadge) {
        activeBadge.textContent = `${totalActive} / ${totalRules} active rule${totalRules === 1 ? '' : 's'}${!isDefEnabled ? ' (Default Frozen)' : ''}`;
      }

      // Render table rows
      const tbody = document.getElementById('modelRoutesTableBody');
      if (!tbody) return;

      // Pinned Row #1: System Default Upstream Router
      let defStatusBadge = isDefEnabled
        ? '<span class="badge-status-active">Active</span>'
        : '<span class="badge-status-inactive" style="color:var(--red); background:rgba(248,81,73,0.15);">Frozen</span>';
      if (defRoute.is_cooling_down) {
        defStatusBadge = `<span class="badge-status-inactive" style="background:rgba(248,81,73,0.2); color:var(--red); border:1px solid rgba(248,81,73,0.4);" title="${UI.escapeHtml(defRoute.cooldown_reason || 'Circuit Open')}">⏳ Cooldown (${Math.ceil((defRoute.cooldown_remaining_seconds || 0) / 60)}m)</span>`;
      } else if (defRoute.circuit_state === 'HALF_OPEN') {
        defStatusBadge = '<span class="badge-status-active" style="background:rgba(210,153,34,0.2); color:#d29922; border:1px solid rgba(210,153,34,0.4);" title="Testing route with canary request">🔬 Canary Probe</span>';
      }
      const defMaxConcVal = defRoute.max_concurrent ?? parseInt(document.getElementById('defaultRouterMaxConcurrent')?.value || '4', 10);
      const defStats = defRoute.limiter_stats || {};
      const defActiveRunning = defStats.active || 0;
      const defWaitingQueued = defStats.queued || defStats.waiting || 0;
      const defRp = defRoute.retry_policy;
      const defRetriesDisabled = (defRp && (defRp.enabled === false || defRp.max_retries === 0));
      const defRetryBadge = defRetriesDisabled
        ? '<span class="badge-status-inactive" style="font-size:10px;" title="Retries disabled (Direct pass-through)">⛔ Off</span>'
        : `<span class="badge-status-active" style="font-size:10px; background:rgba(56,139,253,0.15); color:var(--accent);" title="${defRp?.max_retries ?? 3} retries (${defRp?.mode || 'immediate'})">🔄 ${defRp?.max_retries ?? 3} (${defRp?.mode === 'exponential' ? 'exp' : 'fast'})</span>`;
      const defExcludeBadge = defRoute.exclude_pattern
        ? `<div style="margin-top:3px;"><span class="badge-tag" style="background:rgba(248,81,73,0.15); color:var(--red); font-size:10px;" title="Negative regex: models matching this pattern will NEVER trigger fallback to default upstream">🚫 Exclude: <code>${UI.escapeHtml(defRoute.exclude_pattern)}</code></span></div>`
        : '';
      const defUpstreamVal = defRoute.upstream_url || document.getElementById('proxyConfigUpstream')?.value?.trim() || 'https://openrouter.ai/api/v1';
      const defPrio = defRoute.priority ?? 0;
      const defPattern = defRoute.pattern || '.*';
      const isCatchAll = (p) => !p || p === '.*';
      const poolSize = (prio, pattern) => {
        const members = [...routes.filter(o => o.enabled !== false), ...(isDefEnabled ? [{ ...defRoute, pattern: defPattern }] : [])];
        return members.filter(o => (o.priority ?? 0) === prio && (o.pattern === pattern || isCatchAll(o.pattern) || isCatchAll(pattern))).length;
      };
      const poolBadgeHtml = (n) => n > 1
        ? `<span class="badge-tag" style="background:rgba(88,166,255,0.15); color:var(--accent); margin-left:4px; font-size:9px;" title="Equal-priority pool: ${n} routes share this traffic equally">⚖️ Pool (${n})</span>`
        : '';
      const rewritesBadgeHtml = (r) => {
        const rw = Array.isArray(r.request_rewrites) ? r.request_rewrites : [];
        if (!rw.length) return '';
        const autoN = rw.filter(x => x.source === 'auto').length;
        const tip = rw.map(x => `${x.enabled === false ? '[off] ' : ''}${x.param}: ${x.action}${x.source === 'auto' ? ' (auto)' : ''}`).join('\n');
        return `<span class="badge-tag" style="background:rgba(210,153,34,0.15); color:#d29922; margin-left:6px; font-size:10px;" title="${UI.escapeHtml(tip)}">🧩 ${rw.length} rewrite${rw.length === 1 ? '' : 's'}${autoN ? ` (${autoN} auto)` : ''}</span>`;
      };

      const defaultRowHtml = `
        <tr data-route-id="default" style="${isDefEnabled ? 'background: rgba(59,130,246,0.04);' : 'opacity: 0.6; background: rgba(248,81,73,0.04);'} border-bottom: 2px solid var(--border);">
          <td style="color: var(--text-muted); font-size: 11px;">${defPrio}${poolBadgeHtml(isDefEnabled ? poolSize(defPrio, defPattern) : 0)}</td>
          <td style="font-weight: 600;">
            ${UI.escapeHtml(defRoute.name || 'Default Upstream')}
            <span class="badge-tag" style="background:rgba(139,92,246,0.18); color:var(--purple); font-size:9px; margin-left:4px;" title="The default route cannot be deleted but is otherwise an ordinary route: same priority = same pool">🛡️ DEFAULT</span>
          </td>
          <td>
            <code class="code-tag">${UI.escapeHtml(defPattern)}</code>
            ${defExcludeBadge}
          </td>
          <td class="monospace-input" style="color: var(--accent); font-size: 11px;">
            ${UI.escapeHtml(defUpstreamVal)}
            ${(defRoute.has_api_key || defRoute.api_key) ? '<span class="badge-tag" style="background:rgba(46,160,67,0.15); color:var(--green); margin-left:6px; font-size:10px;" title="Upstream API key stored in .env — replaces client key">🔑 Key Stored</span>' : '<span class="badge-tag" style="opacity:0.5; margin-left:6px; font-size:10px;" title="No API key stored — client Authorization key passes through">Passthrough</span>'}
            ${rewritesBadgeHtml(defRoute)}
          </td>
          <td>
            <span class="concurrency-pill ${defActiveRunning > 0 ? 'active' : ''}" title="Max concurrent slots (Cooldown: ${defRoute.slot_cooldown_ms ?? 50}ms)">${defActiveRunning > 0 ? `${defActiveRunning}/` : ''}${defMaxConcVal}</span>
            ${defWaitingQueued > 0 ? `<span class="concurrency-pill queued" title="${defWaitingQueued} queued in FIFO">Q:${defWaitingQueued}</span>` : ''}
          </td>
          <td>${defRetryBadge}</td>
          <td>${defStatusBadge}</td>
          <td style="text-align: right; white-space: nowrap;">
            ${defRoute.is_cooling_down ? '<button class="btn-icon-action reset-cooldown-btn" title="Reset Cooldown (Restore Route)" data-route-id="default" style="color:var(--accent);">🔄</button>' : ''}
            <button class="btn-icon-action" disabled style="opacity:0.25; cursor:not-allowed;" title="Default route is pinned at top">▲</button>
            <button class="btn-icon-action" disabled style="opacity:0.25; cursor:not-allowed;" title="Default route is pinned at top">▼</button>
            <button class="btn-icon-action toggle-default-enable-btn" title="${isDefEnabled ? 'Freeze / Disable Default Upstream Fallback' : 'Unfreeze / Enable Default Upstream Fallback'}" style="${isDefEnabled ? '' : 'color:var(--accent);'}">⚡</button>
            <button class="btn-icon-action edit-default-route-btn" title="Edit Default Upstream Rule">✏️</button>
            <button class="btn-icon-action danger" disabled style="opacity:0.25; cursor:not-allowed;" title="System default route cannot be deleted">🗑️</button>
          </td>
        </tr>
      `;

      let customRowsHtml = '';
      if (!routes || routes.length === 0) {
        customRowsHtml = `
          <tr>
            <td colspan="8" style="text-align: center; color: var(--text-muted); padding: 12px; font-size: 12px;">
              No custom routing rules configured. All non-excluded models route to the default upstream above.
            </td>
          </tr>
        `;
      } else {
        customRowsHtml = routes.map((r, idx) => {
          const isEnabled = Boolean(r.enabled);
          let statusBadge = isEnabled
            ? '<span class="badge-status-active">Active</span>'
            : '<span class="badge-status-inactive">Disabled</span>';
          if (r.is_cooling_down) {
            statusBadge = `<span class="badge-status-inactive" style="background:rgba(248,81,73,0.2); color:var(--red); border:1px solid rgba(248,81,73,0.4);" title="${UI.escapeHtml(r.cooldown_reason || 'Circuit Open')}">⏳ Cooldown (${Math.ceil((r.cooldown_remaining_seconds || 0) / 60)}m)</span>`;
          } else if (r.circuit_state === 'HALF_OPEN') {
            statusBadge = '<span class="badge-status-active" style="background:rgba(210,153,34,0.2); color:#d29922; border:1px solid rgba(210,153,34,0.4);" title="Testing route with canary request">🔬 Canary Probe</span>';
          }
          const maxConcVal = r.max_concurrent ?? 4;
          const stats = r.limiter_stats || {};
          const activeRunning = stats.active || 0;
          const waitingQueued = stats.queued || stats.waiting || 0;
          const rp = r.retry_policy;
          const retriesDisabled = (rp && (rp.enabled === false || rp.max_retries === 0));
          const retryBadge = retriesDisabled
            ? '<span class="badge-status-inactive" style="font-size:10px;" title="Retries disabled (Direct pass-through)">⛔ Off</span>'
            : `<span class="badge-status-active" style="font-size:10px; background:rgba(56,139,253,0.15); color:var(--accent);" title="${rp?.max_retries ?? 3} retries (${rp?.mode || 'immediate'})">🔄 ${rp?.max_retries ?? 3} (${rp?.mode === 'exponential' ? 'exp' : 'fast'})</span>`;

          const poolBadge = isEnabled ? poolBadgeHtml(poolSize(r.priority ?? 10, r.pattern)) : '';

          const excludeBadge = r.exclude_pattern
            ? `<div style="margin-top:3px;"><span class="badge-tag" style="background:rgba(248,81,73,0.15); color:var(--red); font-size:10px;" title="Negative regex: models matching this pattern will NEVER trigger this route">🚫 Exclude: <code>${UI.escapeHtml(r.exclude_pattern)}</code></span></div>`
            : '';

          return `
            <tr data-route-id="${r.id}" style="${isEnabled ? '' : 'opacity: 0.6;'}">
              <td style="color: var(--text-muted); font-size: 11px;">${r.priority ?? (idx + 1)}${poolBadge}</td>
              <td style="font-weight: 500;">${UI.escapeHtml(r.name || 'Rule ' + (idx + 1))}</td>
              <td>
                <code class="code-tag">${UI.escapeHtml(r.pattern)}</code>
                ${excludeBadge}
              </td>
              <td class="monospace-input" style="color: var(--accent); font-size: 11px;">
                ${UI.escapeHtml(r.upstream_url)}
                ${(r.has_api_key || r.api_key) ? '<span class="badge-tag" style="background:rgba(46,160,67,0.15); color:var(--green); margin-left:6px; font-size:10px;" title="Upstream API key stored in .env — replaces client key">🔑 Key Stored</span>' : '<span class="badge-tag" style="opacity:0.5; margin-left:6px; font-size:10px;" title="No API key stored — client Authorization key passes through">Passthrough</span>'}
                ${rewritesBadgeHtml(r)}
              </td>
              <td>
                <span class="concurrency-pill ${activeRunning > 0 ? 'active' : ''}" title="Max concurrent slots (Cooldown: ${r.slot_cooldown_ms ?? 50}ms)">${activeRunning > 0 ? `${activeRunning}/` : ''}${maxConcVal}</span>
                ${waitingQueued > 0 ? `<span class="concurrency-pill queued" title="${waitingQueued} queued in FIFO">Q:${waitingQueued}</span>` : ''}
              </td>
              <td>${retryBadge}</td>
              <td>${statusBadge}</td>
              <td style="text-align: right; white-space: nowrap;">
                ${r.is_cooling_down ? `<button class="btn-icon-action reset-cooldown-btn" title="Reset Cooldown (Restore Route)" data-route-id="${r.id}" style="color:var(--accent);">🔄</button>` : ''}
                <button class="btn-icon-action move-up-btn" title="Move Up" data-idx="${idx}" ${idx === 0 ? 'disabled style="opacity:0.3;"' : ''}>▲</button>
                <button class="btn-icon-action move-down-btn" title="Move Down" data-idx="${idx}" ${idx === routes.length - 1 ? 'disabled style="opacity:0.3;"' : ''}>▼</button>
                <button class="btn-icon-action toggle-enable-btn" title="${isEnabled ? 'Disable' : 'Enable'}" data-idx="${idx}">⚡</button>
                <button class="btn-icon-action edit-route-btn" title="Edit Rule" data-idx="${idx}">✏️</button>
                <button class="btn-icon-action danger delete-route-btn" title="Delete Rule" data-idx="${idx}">🗑️</button>
              </td>
            </tr>
          `;
        }).join('');
      }

      const tableWrapper = tbody.closest('.table-responsive');
      const prevScrollTop = tableWrapper ? tableWrapper.scrollTop : 0;
      tbody.innerHTML = defaultRowHtml + customRowsHtml;
      if (tableWrapper) {
        tableWrapper.scrollTop = prevScrollTop;
      }

      // Attach reset cooldown button listeners
      tbody.querySelectorAll('.reset-cooldown-btn').forEach(btn => {
        btn.addEventListener('click', async () => {
          const routeId = btn.dataset.routeId;
          try {
            const data = await TelemetryAPI.resetRouteCooldown(routeId);
            if (data.success) {
              UI.showToast(`Circuit breaker reset: ${data.message || routeId}`);
              await loadRoutesConfig();
            } else {
              UI.showToast(`Failed to reset: ${data.error || 'Unknown error'}`, true);
            }
          } catch (e) {
            UI.showToast(`Error resetting route: ${e.message}`, true);
          }
        });
      });

      // Attach table action handlers for Default Route
      tbody.querySelectorAll('.toggle-default-enable-btn').forEach(btn => {
        btn.addEventListener('click', () => {
          if (!State.routesConfig.default_route) State.routesConfig.default_route = {};
          const curr = State.routesConfig.default_route.enabled !== false;
          State.routesConfig.default_route.enabled = !curr;
          renderRoutesUI();
          saveAllRoutesConfig(false);
        });
      });

      tbody.querySelectorAll('.edit-default-route-btn').forEach(btn => {
        btn.addEventListener('click', () => {
          const def = State.routesConfig.default_route || {};
          openRouteModal({
            id: 'default',
            is_default: true,
            name: def.name || 'Default Upstream',
            pattern: def.pattern || '.*',
            exclude_pattern: def.exclude_pattern || '',
            upstream_url: def.upstream_url || document.getElementById('proxyConfigUpstream')?.value?.trim() || 'https://openrouter.ai/api/v1',
            api_key: def.api_key || '',
            api_key_env: def.api_key_env || null,
            priority: def.priority ?? 0,
            max_concurrent: def.max_concurrent ?? parseInt(document.getElementById('defaultRouterMaxConcurrent')?.value || '4', 10),
            slot_cooldown_ms: def.slot_cooldown_ms ?? 50,
            retry_policy: def.retry_policy,
            request_rewrites: def.request_rewrites || [],
            enabled: def.enabled !== false
          });
        });
      });

      // Attach table action handlers for Custom Routes
      tbody.querySelectorAll('.move-up-btn').forEach(btn => {
        btn.addEventListener('click', (e) => {
          const idx = parseInt(btn.dataset.idx, 10);
          if (idx > 0) {
            const tempPrio = routes[idx].priority;
            const prevPrio = routes[idx - 1].priority;
            if (tempPrio !== prevPrio) {
              routes[idx].priority = prevPrio;
              routes[idx - 1].priority = tempPrio;
            }
            const temp = routes[idx];
            routes[idx] = routes[idx - 1];
            routes[idx - 1] = temp;
            renderRoutesUI();
            saveAllRoutesConfig(false);
          }
        });
      });

      tbody.querySelectorAll('.move-down-btn').forEach(btn => {
        btn.addEventListener('click', (e) => {
          const idx = parseInt(btn.dataset.idx, 10);
          if (idx < routes.length - 1) {
            const tempPrio = routes[idx].priority;
            const nextPrio = routes[idx + 1].priority;
            if (tempPrio !== nextPrio) {
              routes[idx].priority = nextPrio;
              routes[idx + 1].priority = tempPrio;
            }
            const temp = routes[idx];
            routes[idx] = routes[idx + 1];
            routes[idx + 1] = temp;
            renderRoutesUI();
            saveAllRoutesConfig(false);
          }
        });
      });

      tbody.querySelectorAll('.toggle-enable-btn').forEach(btn => {
        btn.addEventListener('click', () => {
          const idx = parseInt(btn.dataset.idx, 10);
          routes[idx].enabled = !routes[idx].enabled;
          renderRoutesUI();
          saveAllRoutesConfig(false);
        });
      });

      tbody.querySelectorAll('.edit-route-btn').forEach(btn => {
        btn.addEventListener('click', () => {
          const idx = parseInt(btn.dataset.idx, 10);
          openRouteModal(routes[idx]);
        });
      });

      tbody.querySelectorAll('.delete-route-btn').forEach(btn => {
        btn.addEventListener('click', () => {
          const idx = parseInt(btn.dataset.idx, 10);
          if (confirm(`Delete route rule "${routes[idx].name || routes[idx].pattern}"?`)) {
            routes.splice(idx, 1);
            renderRoutesUI();
            saveAllRoutesConfig(false);
          }
        });
      });
    } catch (err) {
      console.error('Error rendering routes UI:', err);
    }
  }

  function openRouteModal(rule = null) {
    const modal = document.getElementById('routeModal');
    if (!modal) return;
    const titleEl = document.getElementById('routeModalTitle');
    const defaultNoticeEl = document.getElementById('modalDefaultRouteNotice');
    const idInput = document.getElementById('modalRouteId');
    const nameInput = document.getElementById('modalRouteName');
    const patternInput = document.getElementById('modalRoutePattern');
    const patternBadgeEl = document.getElementById('modalPatternValidityBadge');
    const patternHelpEl = document.getElementById('modalRoutePatternHelp');
    const excludePatternInput = document.getElementById('modalRouteExcludePattern');
    const excludeBadgeEl = document.getElementById('modalExcludePatternValidityBadge');
    const upstreamInput = document.getElementById('modalRouteUpstream');
    const apiKeyInput = document.getElementById('modalRouteApiKey');
    const toggleApiKeyBtn = document.getElementById('toggleApiKeyVisibilityBtn');
    const priorityInput = document.getElementById('modalRoutePriority');
    const strategyInput = document.getElementById('modalRouteStrategy');
    const maxConcInput = document.getElementById('modalRouteMaxConcurrent');
    const slotCdInput = document.getElementById('modalRouteSlotCooldown');
    const maxRetriesInput = document.getElementById('modalRouteMaxRetries');
    const retryModeInput = document.getElementById('modalRouteRetryMode');
    const enabledInput = document.getElementById('modalRouteEnabled');

    if (toggleApiKeyBtn && apiKeyInput) {
      apiKeyInput.type = 'password';
      toggleApiKeyBtn.textContent = '👁️ Show';
    }

    const isDefault = Boolean(rule && (rule.is_default || rule.id === 'default'));

    if (isDefault) {
      if (defaultNoticeEl) defaultNoticeEl.style.display = 'block';
      titleEl.textContent = '✏️ Edit Default Upstream Route';
      idInput.value = 'default';
      nameInput.value = rule.name || 'Default Upstream';
      patternInput.value = rule.pattern || '.*';
      patternInput.disabled = false;
      if (patternHelpEl) patternHelpEl.textContent = "Default route pattern (usually '.*'). It competes with other routes on priority like any route.";
      if (excludePatternInput) excludePatternInput.value = rule.exclude_pattern || '';
      upstreamInput.value = rule.upstream_url || '';
      if (apiKeyInput) apiKeyInput.value = rule.api_key || '';
      priorityInput.value = rule.priority ?? 0;
      priorityInput.disabled = false;
      if (strategyInput) {
        strategyInput.value = 'inherit';
        strategyInput.disabled = true;
      }
      if (maxConcInput) maxConcInput.value = rule.max_concurrent ?? 4;
      if (slotCdInput) slotCdInput.value = rule.slot_cooldown_ms ?? 50;
      if (maxRetriesInput) maxRetriesInput.value = (rule.retry_policy?.enabled === false) ? 0 : (rule.retry_policy?.max_retries ?? 3);
      if (retryModeInput) retryModeInput.value = rule.retry_policy?.mode || 'immediate';
      enabledInput.checked = rule.enabled !== false;
    } else if (rule) {
      if (defaultNoticeEl) defaultNoticeEl.style.display = 'none';
      titleEl.textContent = '✏️ Edit Model Route Rule';
      idInput.value = rule.id || '';
      nameInput.value = rule.name || '';
      patternInput.value = rule.pattern || '';
      patternInput.disabled = false;
      if (patternHelpEl) patternHelpEl.textContent = 'Standard Python regular expression matched case-insensitively against the requested model string.';
      if (excludePatternInput) excludePatternInput.value = rule.exclude_pattern || '';
      upstreamInput.value = rule.upstream_url || '';
      if (apiKeyInput) apiKeyInput.value = rule.api_key || '';
      priorityInput.value = rule.priority ?? 10;
      priorityInput.disabled = false;
      if (strategyInput) {
        strategyInput.value = rule.strategy || 'inherit';
        strategyInput.disabled = false;
      }
      if (maxConcInput) maxConcInput.value = rule.max_concurrent ?? 4;
      if (slotCdInput) slotCdInput.value = rule.slot_cooldown_ms ?? 50;
      if (maxRetriesInput) maxRetriesInput.value = (rule.retry_policy?.enabled === false) ? 0 : (rule.retry_policy?.max_retries ?? 3);
      if (retryModeInput) retryModeInput.value = rule.retry_policy?.mode || 'immediate';
      enabledInput.checked = rule.enabled !== false;
    } else {
      if (defaultNoticeEl) defaultNoticeEl.style.display = 'none';
      titleEl.textContent = '➕ Add Model Route Rule';
      idInput.value = '';
      nameInput.value = '';
      patternInput.value = '';
      patternInput.disabled = false;
      if (patternHelpEl) patternHelpEl.textContent = 'Standard Python regular expression matched case-insensitively against the requested model string.';
      if (excludePatternInput) excludePatternInput.value = '';
      upstreamInput.value = document.getElementById('proxyConfigUpstream')?.value || State.routesConfig?.default_route?.upstream_url || 'https://openrouter.ai/api/v1';
      if (apiKeyInput) apiKeyInput.value = '';
      priorityInput.value = 100;
      priorityInput.disabled = false;
      if (strategyInput) {
        strategyInput.value = 'inherit';
        strategyInput.disabled = false;
      }
      if (maxConcInput) maxConcInput.value = 4;
      if (slotCdInput) slotCdInput.value = 50;
      if (maxRetriesInput) maxRetriesInput.value = 3;
      if (retryModeInput) retryModeInput.value = 'immediate';
      enabledInput.checked = true;
    }

    // Refresh pattern validity badge
    if (patternBadgeEl) {
      const pVal = patternInput.value.trim();
      if (!pVal) {
        patternBadgeEl.textContent = 'Required';
        patternBadgeEl.style.color = 'var(--text-muted)';
      } else {
        try {
          new RegExp(pVal);
          patternBadgeEl.textContent = 'Valid Regex';
          patternBadgeEl.style.color = 'var(--green)';
        } catch {
          patternBadgeEl.textContent = 'Invalid Regex';
          patternBadgeEl.style.color = 'var(--red)';
        }
      }
    }

    // Refresh exclude pattern validity badge
    if (excludeBadgeEl && excludePatternInput) {
      const eVal = excludePatternInput.value.trim();
      if (!eVal) {
        excludeBadgeEl.textContent = 'Optional';
        excludeBadgeEl.style.color = 'var(--text-muted)';
      } else {
        try {
          new RegExp(eVal);
          excludeBadgeEl.textContent = 'Valid Regex';
          excludeBadgeEl.style.color = 'var(--green)';
        } catch {
          excludeBadgeEl.textContent = 'Invalid Regex';
          excludeBadgeEl.style.color = 'var(--red)';
        }
      }
    }

    // Request rewrites + .env key reference
    renderRewriteRows(Array.isArray(rule?.request_rewrites) ? rule.request_rewrites : []);
    const envNameEl = document.getElementById('modalRouteApiKeyEnvName');
    if (envNameEl) {
      const rid = rule?.id || 'new route';
      envNameEl.textContent = rule?.api_key_env || ('LLM_PROXY_KEY_' + String(rid).toUpperCase().replace(/[^A-Z0-9]+/g, '_'));
    }

    modal.classList.add('open');
    nameInput.focus();
  }

  // ── Request rewrite editor (per route) ─────────────────────────────────
  const REWRITE_ACTIONS = [
    ['allow', 'allow (LiteLLM passthrough)'],
    ['map_values', 'map values'],
    ['rename', 'rename'],
    ['set', 'set value'],
    ['drop', 'drop'],
  ];

  function rewriteExtraValue(rw) {
    if (!rw) return '';
    if (rw.action === 'rename') return rw.to || '';
    if (rw.action === 'map_values') {
      return Object.entries(rw.values || {}).map(([k, v]) => {
        if (v === null) return `${k}=null`;
        if (typeof v === 'string' && !/^(null|true|false|-?\d+(\.\d+)?)$/.test(v)) return `${k}=${v}`;
        return `${k}=${JSON.stringify(v)}`;
      }).join(', ');
    }
    if (rw.action === 'set') { try { return JSON.stringify(rw.value); } catch { return ''; } }
    return '';
  }

  function parseRewriteScalar(valStr) {
    if (/^(null|true|false|-?\d+(\.\d+)?|".*")$/.test(valStr)) {
      try { return JSON.parse(valStr); } catch { return valStr; }
    }
    return valStr;
  }

  function rewriteExtraPlaceholder(action) {
    if (action === 'rename') return 'target key, e.g. max_completion_tokens';
    if (action === 'map_values') return 'e.g. minimal=low, xhigh=high';
    if (action === 'set') return 'JSON value, e.g. true or "low"';
    return '(no extra value)';
  }

  function renderRewriteRows(rules) {
    const list = document.getElementById('modalRewritesList');
    if (!list) return;
    list.innerHTML = '';
    (rules || []).forEach(rw => list.appendChild(buildRewriteRow(rw)));
    if (!rules || !rules.length) {
      const empty = document.createElement('div');
      empty.className = 'rewrite-empty';
      empty.style.cssText = 'font-size: 11px; color: var(--text-muted); padding: 4px 0;';
      empty.textContent = 'No rewrites: requests are forwarded to this route unchanged.';
      list.appendChild(empty);
    }
  }

  function buildRewriteRow(rw = {}) {
    const row = document.createElement('div');
    row.className = 'rewrite-row';
    row.dataset.id = rw.id || '';
    row.dataset.source = rw.source || 'manual';
    row.dataset.meta = JSON.stringify({ learned_at: rw.learned_at, evidence: rw.evidence, hits: rw.hits, last_applied: rw.last_applied, note: rw.note });
    row.style.cssText = 'display: grid; grid-template-columns: 18px 1.1fr 1fr 1.3fr 1fr auto auto; gap: 4px; align-items: center;';
    const action = rw.action || 'allow';
    const isAuto = rw.source === 'auto';
    const tip = isAuto
      ? `Auto-learned ${rw.learned_at || ''}${rw.hits ? ` · applied ${rw.hits}×` : ''}\n${rw.evidence || ''}`
      : (rw.hits ? `Applied ${rw.hits}×` : 'Manual rule');
    row.innerHTML = `
      <input type="checkbox" class="rw-enabled" ${rw.enabled === false ? '' : 'checked'} title="Enabled">
      <input type="text" class="proxy-input monospace-input rw-param" style="height: 26px; font-size: 11px;" placeholder="param (e.g. reasoning_effort)" value="${UI.escapeHtml(rw.param || '')}">
      <select class="proxy-input rw-action" style="height: 26px; font-size: 11px; padding: 2px 4px;">
        ${REWRITE_ACTIONS.map(([v, l]) => `<option value="${v}" ${v === action ? 'selected' : ''}>${l}</option>`).join('')}
      </select>
      <input type="text" class="proxy-input monospace-input rw-extra" style="height: 26px; font-size: 11px;" placeholder="${UI.escapeHtml(rewriteExtraPlaceholder(action))}" value="${UI.escapeHtml(rewriteExtraValue(rw))}">
      <input type="text" class="proxy-input monospace-input rw-models" style="height: 26px; font-size: 11px;" placeholder="models regex (all)" value="${UI.escapeHtml(rw.models || '')}">
      <span class="badge-tag" style="font-size: 9px; ${isAuto ? 'background: rgba(210,153,34,0.18); color: #d29922;' : 'opacity: 0.55;'}" title="${UI.escapeHtml(tip)}">${isAuto ? 'AUTO' : 'MANUAL'}</span>
      <button type="button" class="btn-icon-action danger rw-delete" title="Delete rule">🗑️</button>
    `;
    const actionSel = row.querySelector('.rw-action');
    const extra = row.querySelector('.rw-extra');
    const syncExtra = () => {
      const a = actionSel.value;
      extra.placeholder = rewriteExtraPlaceholder(a);
      extra.disabled = (a === 'allow' || a === 'drop');
      if (extra.disabled) extra.value = '';
    };
    actionSel.addEventListener('change', syncExtra);
    syncExtra();
    row.querySelector('.rw-delete').addEventListener('click', () => {
      row.remove();
      const list = document.getElementById('modalRewritesList');
      if (list && !list.querySelector('.rewrite-row')) renderRewriteRows([]);
    });
    return row;
  }

  function collectRewriteRows() {
    const list = document.getElementById('modalRewritesList');
    if (!list) return { rules: [], error: null };
    const rules = [];
    for (const row of list.querySelectorAll('.rewrite-row')) {
      const param = row.querySelector('.rw-param').value.trim();
      const action = row.querySelector('.rw-action').value;
      const extraRaw = row.querySelector('.rw-extra').value.trim();
      const models = row.querySelector('.rw-models').value.trim();
      if (!param) continue;
      let meta = {};
      try { meta = JSON.parse(row.dataset.meta || '{}') || {}; } catch {}
      const rule = {
        id: row.dataset.id || ('rw_' + Math.random().toString(36).substring(2, 10)),
        enabled: row.querySelector('.rw-enabled').checked,
        param,
        action,
        models: models || null,
        source: row.dataset.source || 'manual',
      };
      for (const k of ['learned_at', 'evidence', 'hits', 'last_applied', 'note']) {
        if (meta[k] !== undefined && meta[k] !== null) rule[k] = meta[k];
      }
      if (models) {
        try { new RegExp(models); } catch (e) { return { rules: [], error: `Invalid models regex in rewrite for '${param}': ${e.message}` }; }
      }
      if (action === 'rename') {
        if (!extraRaw) return { rules: [], error: `Rewrite '${param}': rename needs a target key.` };
        rule.to = extraRaw;
      } else if (action === 'map_values') {
        const values = {};
        for (const pair of extraRaw.split(',')) {
          const [k, ...rest] = pair.split('=');
          if (!k || !k.trim() || !rest.length) continue;
          values[k.trim()] = parseRewriteScalar(rest.join('=').trim());
        }
        if (!Object.keys(values).length) return { rules: [], error: `Rewrite '${param}': map values needs pairs like minimal=low.` };
        rule.values = values;
      } else if (action === 'set') {
        if (!extraRaw) return { rules: [], error: `Rewrite '${param}': set needs a JSON value.` };
        try { rule.value = JSON.parse(extraRaw); } catch { rule.value = extraRaw; }
      }
      rules.push(rule);
    }
    return { rules, error: null };
  }

  function closeRouteModal() {
    const modal = document.getElementById('routeModal');
    if (modal) modal.classList.remove('open');
  }

  async function saveAllRoutesConfig(showAlert = true) {
    if (!State.routesConfig) {
      State.routesConfig = { default_route: {}, routes: [] };
    }
    // Equal priority is always pooled; the legacy global strategy switch no longer exists.
    State.routesConfig.routing_strategy = 'balanced';

    const prevDef = State.routesConfig.default_route || {};
    const defUpstream = (State.userEditingConfig && document.getElementById('proxyConfigUpstream')?.value?.trim())
      ? document.getElementById('proxyConfigUpstream').value.trim()
      : (prevDef.upstream_url || document.getElementById('proxyConfigUpstream')?.value?.trim() || 'https://openrouter.ai/api/v1');
    const defMaxConc = parseInt(document.getElementById('defaultRouterMaxConcurrent')?.value || prevDef.max_concurrent || '4', 10);

    State.routesConfig.default_route = {
      ...prevDef,
      id: 'default',
      name: prevDef.name || 'Default Upstream',
      pattern: prevDef.pattern || '.*',
      priority: prevDef.priority ?? 0,
      exclude_pattern: prevDef.exclude_pattern || null,
      upstream_url: defUpstream,
      api_key: prevDef.api_key || null,
      max_concurrent: defMaxConc,
      slot_cooldown_ms: prevDef.slot_cooldown_ms ?? 50,
      enabled: prevDef.enabled !== false,
      is_default: true,
      retry_policy: prevDef.retry_policy || {
        enabled: true,
        max_retries: 3,
        mode: 'immediate',
        retry_on_status: [429, 503, 529],
        retry_on_body_patterns: [
          "rate limit", "rate_limit", "rate_limit_exceeded",
          "try again", "overloaded", "capacity", "too many requests",
          "resource exhausted", "quota exceeded", "temporarily unavailable"
        ],
        max_retry_after_seconds: 5.0
      }
    };

    if (showAlert) {
      UI.showProxyAlert('Saving model routing rules...', 'info', 0);
    }

    try {
      const res = await TelemetryAPI.saveProxyRoutes(State.routesConfig);
      if (res.success) {
        State.routesConfig = res.config || State.routesConfig;
        if (State.routeDropdownInstance) {
          syncRouteDropdown(State.currentData ? State.currentData.calls : []);
        }
        State.userEditingConfig = false;
        if (State.runningProxyConfig) {
          State.runningProxyConfig.upstream = defUpstream;
        }
        const tokenLimitEl = document.getElementById('proxyConfigTokenLimit');
        if (tokenLimitEl) {
          const desiredTokenLimit = parseTokenLimitFromInput(tokenLimitEl.value);
          try {
            const tbRes = await TelemetryAPI.saveTokenBudget({ token_limit: desiredTokenLimit });
            if (tbRes && tbRes.success) {
              if (State.runningProxyConfig) {
                State.runningProxyConfig.token_limit = desiredTokenLimit;
              }
              if (State.proxyStatus) {
                State.proxyStatus.token_limit = desiredTokenLimit;
                if (tbRes.token_budget) {
                  State.proxyStatus.token_budget = tbRes.token_budget;
                }
                UI.renderProxyStatus(State.proxyStatus);
              }
            }
          } catch (tbErr) {
            console.warn('Token budget save error:', tbErr);
          }
        }
        renderRoutesUI();
        updateProxyConfigDirtyState();
        if (showAlert) {
          const syncMsg = res.proxy_synced ? ' (Hot-synced with active gateway)' : '';
          UI.showProxyAlert(`Routing rules saved successfully!${syncMsg}`, 'success', 4000);
        }
      } else {
        if (showAlert) {
          UI.showProxyAlert(`Failed to save routing rules: ${res.error}`, 'error', 6000);
        }
      }
    } catch (e) {
      if (showAlert) {
        UI.showProxyAlert(`Error saving routing rules: ${e.message}`, 'error', 6000);
      }
    }
  }

  function renderProxyAuthStatus(authData) {
    const badge = document.getElementById('proxyAuthStatusBadge');
    const input = document.getElementById('proxyAccessKeyInput');
    if (badge && authData) {
      if (authData.enabled) {
        const lbls = (authData.labels || []).join(', ');
        badge.textContent = `🔒 Auth Active (${authData.keys_count} key${authData.keys_count === 1 ? '' : 's'})`;
        badge.style.background = 'rgba(46,160,67,0.15)';
        badge.style.color = 'var(--green)';
        badge.title = lbls ? `Active key label(s): ${lbls}` : 'Proxy access authentication enabled';
      } else {
        badge.textContent = '🔓 Open (No Auth)';
        badge.style.background = 'rgba(248,81,73,0.12)';
        badge.style.color = 'var(--red)';
        badge.title = 'No proxy access key configured — anyone reaching this port can use stored upstream keys';
      }
    }
    if (input && document.activeElement !== input && !input.dataset.showingGenerated && authData) {
      input.value = authData.masked_key || '';
    }
  }

  function setupRouteEventListeners() {
    const proxyKeyInput = document.getElementById('proxyAccessKeyInput');
    const toggleProxyKeyBtn = document.getElementById('toggleProxyAccessKeyBtn');
    const copyProxyKeyBtn = document.getElementById('copyProxyAccessKeyBtn');
    const genProxyKeyBtn = document.getElementById('generateProxyAccessKeyBtn');
    const saveProxyKeyBtn = document.getElementById('saveProxyAccessKeyBtn');
    const clearProxyKeyBtn = document.getElementById('clearProxyAccessKeyBtn');

    if (toggleProxyKeyBtn && proxyKeyInput) {
      toggleProxyKeyBtn.addEventListener('click', () => {
        if (proxyKeyInput.type === 'password') {
          proxyKeyInput.type = 'text';
          toggleProxyKeyBtn.textContent = '🔒 Hide';
        } else {
          proxyKeyInput.type = 'password';
          toggleProxyKeyBtn.textContent = '👁️ Show';
        }
      });
    }
    if (copyProxyKeyBtn && proxyKeyInput) {
      copyProxyKeyBtn.addEventListener('click', async () => {
        const val = proxyKeyInput.value.trim();
        if (!val) { UI.showToast('No proxy key to copy.', true); return; }
        try {
          await navigator.clipboard.writeText(val);
          UI.showToast('Proxy access key copied to clipboard.');
        } catch (e) {
          proxyKeyInput.select();
          UI.showToast('Selected key — press Ctrl+C to copy.');
        }
      });
    }
    if (genProxyKeyBtn && proxyKeyInput) {
      genProxyKeyBtn.addEventListener('click', async () => {
        try {
          const res = await TelemetryAPI.saveProxyAuth({ generate: true });
          if (res.success) {
            proxyKeyInput.dataset.showingGenerated = '1';
            proxyKeyInput.type = 'text';
            proxyKeyInput.value = res.generated_key || '';
            if (toggleProxyKeyBtn) toggleProxyKeyBtn.textContent = '🔒 Hide';
            renderProxyAuthStatus(res);
            UI.showToast('Generated new proxy access key and saved to .env — copy it now.');
          } else {
            UI.showToast(res.error || 'Failed to generate proxy key', true);
          }
        } catch (e) {
          UI.showToast(`Error generating proxy key: ${e.message}`, true);
        }
      });
    }
    if (saveProxyKeyBtn && proxyKeyInput) {
      saveProxyKeyBtn.addEventListener('click', async () => {
        try {
          const res = await TelemetryAPI.saveProxyAuth({ access_key: proxyKeyInput.value.trim() });
          if (res.success) {
            delete proxyKeyInput.dataset.showingGenerated;
            proxyKeyInput.type = 'password';
            if (toggleProxyKeyBtn) toggleProxyKeyBtn.textContent = '👁️ Show';
            renderProxyAuthStatus(res);
            UI.showToast(res.message || 'Proxy access key saved.');
          } else {
            UI.showToast(res.error || 'Failed to save proxy key', true);
          }
        } catch (e) {
          UI.showToast(`Error saving proxy key: ${e.message}`, true);
        }
      });
    }
    if (clearProxyKeyBtn && proxyKeyInput) {
      clearProxyKeyBtn.addEventListener('click', async () => {
        if (!confirm('Clear the proxy access key and allow unauthenticated local requests?')) return;
        try {
          const res = await TelemetryAPI.saveProxyAuth({ access_key: '' });
          if (res.success) {
            delete proxyKeyInput.dataset.showingGenerated;
            proxyKeyInput.value = '';
            renderProxyAuthStatus(res);
            UI.showToast(res.message || 'Proxy authentication disabled.');
          } else {
            UI.showToast(res.error || 'Failed to clear proxy key', true);
          }
        } catch (e) {
          UI.showToast(`Error clearing proxy key: ${e.message}`, true);
        }
      });
    }

    const addBtn = document.getElementById('addNewRouteBtn');
    if (addBtn) {
      addBtn.addEventListener('click', () => openRouteModal(null));
    }

    const addRewriteBtn = document.getElementById('addRewriteRuleBtn');
    if (addRewriteBtn) {
      addRewriteBtn.addEventListener('click', () => {
        const list = document.getElementById('modalRewritesList');
        if (!list) return;
        list.querySelectorAll('.rewrite-empty').forEach(el => el.remove());
        const row = buildRewriteRow({ param: 'reasoning_effort', action: 'allow', source: 'manual', enabled: true });
        list.appendChild(row);
        row.querySelector('.rw-param')?.focus();
      });
    }

    const stratSelect = document.getElementById('routesRoutingStrategy');
    if (stratSelect) {
      stratSelect.addEventListener('change', () => {
        if (State.routesConfig) {
          State.routesConfig.routing_strategy = stratSelect.value;
          renderRoutesUI();
          saveAllRoutesConfig(true);
        }
      });
    }

    const saveBtn = document.getElementById('saveRoutesConfigBtn');
    if (saveBtn) {
      saveBtn.addEventListener('click', () => saveAllRoutesConfig(true));
    }

    const closeBtn = document.getElementById('closeRouteModalBtn');
    const cancelBtn = document.getElementById('cancelRouteBtn');
    if (closeBtn) closeBtn.addEventListener('click', closeRouteModal);
    if (cancelBtn) cancelBtn.addEventListener('click', closeRouteModal);

    const saveRuleBtn = document.getElementById('saveRouteRuleBtn');
    if (saveRuleBtn) {
      saveRuleBtn.addEventListener('click', () => {
        const id = document.getElementById('modalRouteId')?.value;
        const isDefault = (id === 'default');
        const name = document.getElementById('modalRouteName')?.value?.trim();
        const pattern = document.getElementById('modalRoutePattern')?.value?.trim();
        const excludePattern = document.getElementById('modalRouteExcludePattern')?.value?.trim() || null;
        const upstream = document.getElementById('modalRouteUpstream')?.value?.trim();
        const apiKey = document.getElementById('modalRouteApiKey')?.value?.trim() ?? '';
        const priority = parseInt(document.getElementById('modalRoutePriority')?.value || (isDefault ? '0' : '10'), 10);
        const strategy = 'balanced';
        const maxConcurrent = Math.max(1, parseInt(document.getElementById('modalRouteMaxConcurrent')?.value || '4', 10));
        const slotCooldown = Math.max(0, parseInt(document.getElementById('modalRouteSlotCooldown')?.value || '50', 10));
        const maxRetries = Math.max(0, parseInt(document.getElementById('modalRouteMaxRetries')?.value || '3', 10));
        const retryMode = document.getElementById('modalRouteRetryMode')?.value || 'immediate';
        const enabled = document.getElementById('modalRouteEnabled')?.checked;
        const rewritesRes = collectRewriteRows();
        if (rewritesRes.error) {
          alert(rewritesRes.error);
          return;
        }
        const requestRewrites = rewritesRes.rules;

        if (!name) {
          alert('Please provide a rule name.');
          return;
        }
        if (!pattern) {
          alert('Please enter a valid regular expression pattern.');
          return;
        }
        try {
          new RegExp(pattern);
        } catch (err) {
          alert(`Invalid regular expression pattern: ${err.message}`);
          return;
        }
        if (excludePattern) {
          try {
            new RegExp(excludePattern);
          } catch (err) {
            alert(`Invalid negative exclude regex: ${err.message}`);
            return;
          }
        }
        if (!upstream) {
          alert('Please provide an upstream target URL.');
          return;
        }

        const retryPolicy = {
          enabled: maxRetries > 0,
          max_retries: maxRetries,
          mode: retryMode,
          retry_on_status: [429, 503, 529],
          retry_on_body_patterns: [
            "rate limit", "rate_limit", "rate_limit_exceeded",
            "try again", "overloaded", "capacity", "too many requests",
            "resource exhausted", "quota exceeded", "temporarily unavailable"
          ],
          max_retry_after_seconds: 5.0
        };

        if (!State.routesConfig) {
          State.routesConfig = { default_route: {}, routes: [] };
        }

        if (isDefault) {
          State.routesConfig.default_route = {
            ...State.routesConfig.default_route,
            id: 'default',
            name,
            pattern,
            priority,
            exclude_pattern: excludePattern,
            upstream_url: upstream,
            api_key: apiKey,
            max_concurrent: maxConcurrent,
            slot_cooldown_ms: slotCooldown,
            retry_policy: retryPolicy,
            request_rewrites: requestRewrites,
            enabled: enabled,
            is_default: true
          };
          const upInput = document.getElementById('proxyConfigUpstream');
          if (upInput && !State.userEditingConfig) upInput.value = upstream;
          const mcInput = document.getElementById('defaultRouterMaxConcurrent');
          if (mcInput) mcInput.value = maxConcurrent;
        } else {
          if (!State.routesConfig.routes) {
            State.routesConfig.routes = [];
          }
          if (id) {
            const idx = State.routesConfig.routes.findIndex(r => r.id === id);
            if (idx !== -1) {
              State.routesConfig.routes[idx] = {
                ...State.routesConfig.routes[idx],
                name,
                pattern,
                exclude_pattern: excludePattern,
                upstream_url: upstream,
                api_key: apiKey,
                priority,
                strategy,
                max_concurrent: maxConcurrent,
                slot_cooldown_ms: slotCooldown,
                retry_policy: retryPolicy,
                request_rewrites: requestRewrites,
                enabled
              };
            }
          } else {
            const newRule = {
              id: 'route_' + Math.random().toString(36).substring(2, 9),
              name,
              pattern,
              exclude_pattern: excludePattern,
              upstream_url: upstream,
              api_key: apiKey,
              priority,
              strategy,
              max_concurrent: maxConcurrent,
              slot_cooldown_ms: slotCooldown,
              retry_policy: retryPolicy,
              request_rewrites: requestRewrites,
              enabled
            };
            State.routesConfig.routes.push(newRule);
          }
          State.routesConfig.routes.sort((a, b) => (b.priority ?? 0) - (a.priority ?? 0));
        }

        closeRouteModal();
        renderRoutesUI();
        saveAllRoutesConfig(true);
      });
    }

    const toggleApiKeyBtn = document.getElementById('toggleApiKeyVisibilityBtn');
    const apiKeyInput = document.getElementById('modalRouteApiKey');
    if (toggleApiKeyBtn && apiKeyInput) {
      toggleApiKeyBtn.addEventListener('click', () => {
        if (apiKeyInput.type === 'password') {
          apiKeyInput.type = 'text';
          toggleApiKeyBtn.textContent = '🔒 Hide';
        } else {
          apiKeyInput.type = 'password';
          toggleApiKeyBtn.textContent = '👁️ Show';
        }
      });
    }

    const patternInput = document.getElementById('modalRoutePattern');
    const badgeEl = document.getElementById('modalPatternValidityBadge');
    if (patternInput && badgeEl) {
      patternInput.addEventListener('input', () => {
        const val = patternInput.value.trim();
        if (!val) {
          badgeEl.textContent = 'Required';
          badgeEl.style.color = 'var(--text-muted)';
          return;
        }
        try {
          new RegExp(val);
          badgeEl.textContent = 'Valid Regex';
          badgeEl.style.color = 'var(--green)';
        } catch (e) {
          badgeEl.textContent = 'Invalid Regex';
          badgeEl.style.color = 'var(--red)';
        }
      });
    }

    const excludeInput = document.getElementById('modalRouteExcludePattern');
    const excludeBadge = document.getElementById('modalExcludePatternValidityBadge');
    if (excludeInput && excludeBadge) {
      excludeInput.addEventListener('input', () => {
        const val = excludeInput.value.trim();
        if (!val) {
          excludeBadge.textContent = 'Optional';
          excludeBadge.style.color = 'var(--text-muted)';
          return;
        }
        try {
          new RegExp(val);
          excludeBadge.textContent = 'Valid Regex';
          excludeBadge.style.color = 'var(--green)';
        } catch (e) {
          excludeBadge.textContent = 'Invalid Regex';
          excludeBadge.style.color = 'var(--red)';
        }
      });
    }

    const testInput = document.getElementById('liveRouteTestInput');
    const testResultEl = document.getElementById('liveRouteTestResult');
    let debounceTimer = null;
    if (testInput && testResultEl) {
      testInput.addEventListener('input', () => {
        clearTimeout(debounceTimer);
        const query = testInput.value.trim();
        if (!query) {
          testResultEl.style.display = 'none';
          return;
        }
        debounceTimer = setTimeout(async () => {
          try {
            const res = await TelemetryAPI.testProxyRoute(query);
            testResultEl.style.display = 'flex';
            const authDesc = res.has_api_key
              ? '<b style="color:var(--green);">Replaced (Stored Upstream Key)</b>'
              : '<b>Passthrough</b>';
            let cascadeHtml = '';
            if (res.candidates && res.candidates.length > 1) {
              const chainDesc = res.candidates.map((c, i) => {
                const isDefTag = c.is_default ? ' <span style="color:var(--purple); font-size:10px;">(Default)</span>' : '';
                return `<span style="white-space:nowrap;"><b>#${i+1}</b> ${UI.escapeHtml(c.route_name)}${isDefTag} (<code>${UI.escapeHtml(c.resolved_upstream)}</code>)</span>`;
              }).join(' <span style="color:var(--accent);">➔</span> ');
              cascadeHtml = `<div style="margin-top:5px; padding-top:4px; border-top:1px dashed rgba(255,255,255,0.15); font-size:0.85em;"><b style="color:var(--accent);">Multi-Priority Overspill Chain (${res.candidates.length} routes):</b> ${chainDesc}</div>`;
            }

            if (res.blocked || !res.route_id) {
              testResultEl.className = 'route-test-result-banner match-blocked';
              testResultEl.innerHTML = `
                <div><b style="color:var(--red);">🚫 Traffic Blocked (HTTP 503):</b> No active route available for model "<code>${UI.escapeHtml(query)}</code>". All matching routes or default upstream are disabled, frozen, or excluded.</div>
              `;
            } else if (!res.is_default) {
              const excludeTag = res.exclude_pattern ? ` &bull; <span style="color:var(--red);">Exclude: <code>${UI.escapeHtml(res.exclude_pattern)}</code></span>` : '';
              testResultEl.className = 'route-test-result-banner match-custom';
              testResultEl.innerHTML = `
                <div><b style="color:var(--green);">✔ Matched Custom Route:</b> "${UI.escapeHtml(res.route_name)}" (Pattern: <code>${UI.escapeHtml(res.pattern_matched)}</code>${excludeTag})</div>
                <div>Target URL: <b>${UI.escapeHtml(res.resolved_upstream)}</b> &bull; Client Auth: ${authDesc} &bull; Max Conc: <b>${res.max_concurrent || 4}</b></div>
                ${cascadeHtml}
              `;
            } else {
              const excludeTag = res.exclude_pattern ? ` &bull; <span style="color:var(--red);">Exclude: <code>${UI.escapeHtml(res.exclude_pattern)}</code></span>` : '';
              testResultEl.className = 'route-test-result-banner match-default';
              testResultEl.innerHTML = `
                <div><b style="color:var(--purple);">⚡ Fallback to Default Router:</b> "${UI.escapeHtml(res.route_name)}"${excludeTag}</div>
                <div>Target URL: <b>${UI.escapeHtml(res.resolved_upstream)}</b> &bull; Client Auth: ${authDesc} &bull; Max Conc: <b>${res.max_concurrent || 4}</b></div>
                ${cascadeHtml}
              `;
            }
          } catch (err) {
            testResultEl.style.display = 'flex';
            testResultEl.className = 'route-test-result-banner';
            testResultEl.innerHTML = `<span style="color:var(--red);">Test error: ${err.message}</span>`;
          }
        }, 150);
      });
    }
  }

  /**
   * Setup Gateway Control Listeners and Actions
   */
  function setupProxyControl() {
    // Render stored upstream history options
    renderUpstreamHistoryOptions();
    loadProxyRoutes();
    setupRouteEventListeners();

    // Top header badge click -> switch to control panel tab
    const headerBadge = document.getElementById('proxyHeaderBadge');
    if (headerBadge) {
      headerBadge.addEventListener('click', () => {
        switchTab('controlPanelTab');
        loadProxyRoutes();
      });
    }

    const headerConcurrencyBadge = document.getElementById('headerConcurrencyBadge');
    if (headerConcurrencyBadge) {
      headerConcurrencyBadge.addEventListener('click', () => {
        switchTab('controlPanelTab');
      });
    }

    const badgeWrapper = document.getElementById('headerConcurrencyBadgeWrapper');
    const concurrencyDropdown = document.getElementById('headerConcurrencyDropdown');
    if (badgeWrapper && concurrencyDropdown) {
      let closeTimer = null;
      const show = () => {
        if (closeTimer) clearTimeout(closeTimer);
        concurrencyDropdown.classList.add('open');
      };
      const hide = () => {
        closeTimer = setTimeout(() => {
          concurrencyDropdown.classList.remove('open');
        }, 150);
      };

      badgeWrapper.addEventListener('mouseenter', show);
      badgeWrapper.addEventListener('mouseleave', hide);
      badgeWrapper.addEventListener('mouseover', show);
      badgeWrapper.addEventListener('focusin', show);
      badgeWrapper.addEventListener('focusout', hide);

      concurrencyDropdown.addEventListener('mouseenter', show);
      concurrencyDropdown.addEventListener('mouseleave', hide);
      concurrencyDropdown.addEventListener('mouseover', show);
    }

    // Proxy configuration input listeners for dirty state tracking
    const portInput = document.getElementById('proxyConfigPort');
    const hostInput = document.getElementById('proxyConfigHost');
    const tokenLimitInput = document.getElementById('proxyConfigTokenLimit');
    const upstreamInput = document.getElementById('proxyConfigUpstream');
    const defMaxConcInput = document.getElementById('defaultRouterMaxConcurrent');
    if (defMaxConcInput) {
      defMaxConcInput.addEventListener('input', () => { State.userEditingConfig = true; });
      defMaxConcInput.addEventListener('change', () => { State.userEditingConfig = true; });
    }

    if (portInput) {
      portInput.addEventListener('input', () => { State.userEditingConfig = true; updateProxyConfigDirtyState(); });
      portInput.addEventListener('change', () => { State.userEditingConfig = true; updateProxyConfigDirtyState(); });
    }
    if (hostInput) {
      hostInput.addEventListener('input', () => { State.userEditingConfig = true; updateProxyConfigDirtyState(); });
      hostInput.addEventListener('change', () => { State.userEditingConfig = true; updateProxyConfigDirtyState(); });
    }
    if (tokenLimitInput) {
      tokenLimitInput.addEventListener('input', () => { State.userEditingConfig = true; updateProxyConfigDirtyState(); });
      tokenLimitInput.addEventListener('change', () => { State.userEditingConfig = true; updateProxyConfigDirtyState(); });
    }
    if (upstreamInput) {
      upstreamInput.addEventListener('input', () => { State.userEditingConfig = true; updateProxyConfigDirtyState(); });
      upstreamInput.addEventListener('change', () => { State.userEditingConfig = true; updateProxyConfigDirtyState(); });
    }

    // Quick select history dropdown
    const upstreamQuickSelect = document.getElementById('proxyUpstreamQuickSelect');
    if (upstreamQuickSelect) {
      upstreamQuickSelect.addEventListener('change', () => {
        if (upstreamInput && upstreamQuickSelect.value) {
          upstreamInput.value = upstreamQuickSelect.value;
          upstreamQuickSelect.selectedIndex = 0;
          State.userEditingConfig = true;
          updateProxyConfigDirtyState();
        }
      });
    }

    // Discard / Reset button
    const resetBtn = document.getElementById('proxyResetConfigBtn');
    if (resetBtn) {
      resetBtn.addEventListener('click', () => {
        resetProxyConfigInputs();
        UI.showProxyAlert('Configuration edits discarded.', 'info', 2500);
      });
    }

    // Start Gateway button
    const startBtn = document.getElementById('proxyStartBtn');
    if (startBtn) {
      startBtn.addEventListener('click', async () => {
        const port = parseInt(document.getElementById('proxyConfigPort')?.value || '9090', 10);
        const host = document.getElementById('proxyConfigHost')?.value || '0.0.0.0';
        const tokenLimit = parseTokenLimitFromInput(document.getElementById('proxyConfigTokenLimit')?.value);
        const upstream = document.getElementById('proxyConfigUpstream')?.value?.trim() || State.routesConfig?.default_route?.upstream_url || 'https://openrouter.ai/api/v1';

        // Pre-save routes config to disk
        if (State.routesConfig) {
          if (!State.routesConfig.default_route) State.routesConfig.default_route = {};
          State.routesConfig.default_route.upstream_url = upstream;
          try {
            await TelemetryAPI.saveProxyRoutes(State.routesConfig);
          } catch (e) {
            console.warn('Pre-save routes error:', e);
          }
        }

        State.userEditingConfig = false;
        startBtn.disabled = true;
        saveUpstreamToHistory(upstream);
        UI.showProxyAlert(`Starting proxy gateway on port ${port}...`, 'info', 0);
        try {
          const res = await TelemetryAPI.startProxy({ port, host, upstream, token_limit: tokenLimit });
          if (res.success) {
            UI.showProxyAlert(res.message || 'Proxy started successfully.', 'success', 5000);
            if (res.status) {
              State.proxyStatus = res.status;
              State.runningProxyConfig = {
                port: res.status.port || port,
                host: res.status.host || host,
                token_limit: resolveRawTokenLimit(res.status.token_limit, tokenLimit),
                upstream: res.status.upstream || upstream
              };
              UI.renderProxyStatus(res.status);
              updateProxyConfigDirtyState();
            }
          } else {
            UI.showProxyAlert(res.error || 'Failed to start proxy.', 'error', 8000);
          }
        } catch (err) {
          UI.showProxyAlert(`Start error: ${err.message}`, 'error', 8000);
        } finally {
          startBtn.disabled = false;
          if (State.activeTab === 'controlPanelTab') {
            await loadControlPanelBundle(true);
          } else {
            await loadProxyStatus();
          }
        }
      });
    }

    // Stop Gateway button
    const stopBtn = document.getElementById('proxyStopBtn');
    if (stopBtn) {
      stopBtn.addEventListener('click', async () => {
        if (!confirm('Are you sure you want to stop the LLM Telemetry Proxy gateway?')) return;
        stopBtn.disabled = true;
        UI.showProxyAlert('Stopping proxy gateway...', 'info', 0);
        try {
          const res = await TelemetryAPI.stopProxy({ force: true });
          if (res.success) {
            UI.showProxyAlert(res.message || 'Proxy stopped successfully.', 'success', 5000);
            if (State.proxyStatus) State.proxyStatus.running = false;
            if (State.runningProxyConfig) State.runningProxyConfig.running = false;
            UI.renderProxyStatus(State.proxyStatus || { running: false });
            updateProxyConfigDirtyState();
          } else {
            UI.showProxyAlert(res.error || 'Failed to stop proxy.', 'error', 8000);
          }
        } catch (err) {
          UI.showProxyAlert(`Stop error: ${err.message}`, 'error', 8000);
        } finally {
          stopBtn.disabled = false;
          if (State.activeTab === 'controlPanelTab') {
            await loadControlPanelBundle(false);
          } else {
            await loadProxyStatus();
          }
        }
      });
    }

    // Restart Gateway button
    const restartBtn = document.getElementById('proxyRestartBtn');
    if (restartBtn) {
      restartBtn.addEventListener('click', async () => {
        const port = parseInt(document.getElementById('proxyConfigPort')?.value || '9090', 10);
        const host = document.getElementById('proxyConfigHost')?.value || '0.0.0.0';
        const tokenLimit = parseTokenLimitFromInput(document.getElementById('proxyConfigTokenLimit')?.value);
        const upstream = document.getElementById('proxyConfigUpstream')?.value?.trim() || State.routesConfig?.default_route?.upstream_url || 'https://openrouter.ai/api/v1';

        // Pre-save routes config to disk
        if (State.routesConfig) {
          if (!State.routesConfig.default_route) State.routesConfig.default_route = {};
          State.routesConfig.default_route.upstream_url = upstream;
          try {
            await TelemetryAPI.saveProxyRoutes(State.routesConfig);
          } catch (e) {
            console.warn('Pre-save routes error:', e);
          }
        }

        State.userEditingConfig = false;
        restartBtn.disabled = true;
        saveUpstreamToHistory(upstream);
        UI.showProxyAlert(`Restarting proxy gateway on port ${port}...`, 'info', 0);
        try {
          const res = await TelemetryAPI.restartProxy({ port, host, upstream, token_limit: tokenLimit });
          if (res.success) {
            UI.showProxyAlert(res.message || 'Proxy restarted successfully.', 'success', 5000);
            if (res.status) {
              State.proxyStatus = res.status;
              State.runningProxyConfig = {
                port: res.status.port || port,
                host: res.status.host || host,
                token_limit: resolveRawTokenLimit(res.status.token_limit, tokenLimit),
                upstream: res.status.upstream || upstream
              };
              UI.renderProxyStatus(res.status);
              updateProxyConfigDirtyState();
            }
          } else {
            UI.showProxyAlert(res.error || 'Failed to restart proxy.', 'error', 8000);
          }
        } catch (err) {
          UI.showProxyAlert(`Restart error: ${err.message}`, 'error', 8000);
        } finally {
          restartBtn.disabled = false;
          if (State.activeTab === 'controlPanelTab') {
            await loadControlPanelBundle(true);
          } else {
            await loadProxyStatus();
          }
        }
      });
    }

    // Log Refresh button
    const logRefreshBtn = document.getElementById('proxyLogRefreshBtn');
    if (logRefreshBtn) {
      logRefreshBtn.addEventListener('click', async () => {
        await loadProxyLogs();
      });
    }

    // Log Lines select change
    const logLinesSelect = document.getElementById('proxyLogLinesSelect');
    if (logLinesSelect) {
      logLinesSelect.addEventListener('change', () => {
        loadProxyLogs();
      });
    }

    // Log Clear button
    const logClearBtn = document.getElementById('proxyLogClearBtn');
    if (logClearBtn) {
      logClearBtn.addEventListener('click', async () => {
        if (!confirm('Clear the proxy log file?')) return;
        try {
          await TelemetryAPI.clearProxyLogs();
          await loadProxyLogs();
          UI.showProxyAlert('Proxy logs cleared.', 'info', 3000);
        } catch (err) {
          UI.showProxyAlert(`Failed to clear logs: ${err.message}`, 'error', 5000);
        }
      });
    }

    // Tab/window activation listeners: throttled refresh on focus with 10s cooldown
    let _lastTabActivation = 0;
    const onTabActivated = () => {
      if (document.hidden || document.visibilityState !== 'visible') return;
      const now = Date.now();
      if (now - _lastTabActivation < 10000) return; // 10s minimum throttle
      _lastTabActivation = now;

      if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;

      if (State.activeTab === 'controlPanelTab') {
        loadControlPanelBundle(false);
      } else {
        loadProxyStatus();
      }
    };
    document.addEventListener('visibilitychange', onTabActivated);
    window.addEventListener('focus', onTabActivated);

    // Run DB Compress button
    const runDbCompressBtn = document.getElementById('runDbCompressBtn');
    if (runDbCompressBtn) {
      runDbCompressBtn.addEventListener('click', async () => {
        if (!confirm('Run database compression? A verified WAL-safe backup (llm_telemetry.db.bak) will be created and saved on disk before compressing. Recent 30 days remain untouched; older calls are rolled up into 30-day summary buckets.')) return;
        runDbCompressBtn.disabled = true;
        runDbCompressBtn.textContent = '⏳ Backing up & Compressing...';
        UI.showProxyAlert('Creating verified backup and running database compression...', 'info', 0);
        const prevFp = State.healthData ? State.healthData.db_fingerprint : null;
        let didMutate = false;
        try {
          const res = await TelemetryAPI.runDbCompress({ keep_backup: true });
          if (res.success) {
            const outText = res.output || '';
            didMutate = !outText.includes('No uncompacted historical data');
            UI.showProxyAlert('Database compression completed successfully!', 'success', 6000);
            alert(`Database Compression Result:\n\n${outText}`);
          } else {
            UI.showProxyAlert(`Database compression finished with warnings/errors.`, 'error', 8000);
            alert(`Database Compression Output:\n\n${res.output || res.error}`);
          }
        } catch (err) {
          UI.showProxyAlert(`Compression error: ${err.message}`, 'error', 8000);
        } finally {
          runDbCompressBtn.disabled = false;
          runDbCompressBtn.textContent = '⚡ Run Database Compression (db_compress.py)';
          await loadHealth();
          const newFp = State.healthData ? State.healthData.db_fingerprint : null;
          const fpChanged = Boolean(prevFp && newFp && prevFp !== newFp);
          if (didMutate || fpChanged) {
            if (typeof TelemetryStore !== 'undefined') {
              try { await TelemetryStore.clearAll(); } catch (e) {}
            }
            await refresh(true);
          }
        }
      });
    }

    // Raw Payload Logging Toggle button
    const rawLogToggleBtn = document.getElementById('rawLogToggleBtn');
    if (rawLogToggleBtn) {
      rawLogToggleBtn.addEventListener('click', async () => {
        try {
          rawLogToggleBtn.disabled = true;
          const res = await TelemetryAPI.toggleRawLog();
          UI.showRawLogAlert(res.message || 'Raw logging toggled.', 'info', 3500);
          await loadRawLogStatus();
        } catch (err) {
          UI.showRawLogAlert(`Toggle error: ${err.message}`, 'error', 5000);
        } finally {
          rawLogToggleBtn.disabled = false;
        }
      });
    }

    // Open Standalone Inspector Window button
    const openInspectorBtn = document.getElementById('openInspectorBtn');
    if (openInspectorBtn) {
      openInspectorBtn.addEventListener('click', () => {
        const url = (TelemetryAPI.BASE_URL || '') + '/inspector';
        window.open(url, '_blank', 'noopener,noreferrer');
      });
    }

    // Clear Raw Log File button
    const rawLogClearBtn = document.getElementById('rawLogClearBtn');
    if (rawLogClearBtn) {
      rawLogClearBtn.addEventListener('click', async () => {
        if (!confirm('Are you sure you want to clear the raw JSON payloads file (logger/payloads.jsonl)?')) return;
        try {
          rawLogClearBtn.disabled = true;
          const res = await TelemetryAPI.clearRawLogs();
          UI.showRawLogAlert(res.message || 'Logger file cleared.', 'success', 3500);
          await loadRawLogStatus();
        } catch (err) {
          UI.showRawLogAlert(`Clear error: ${err.message}`, 'error', 5000);
        } finally {
          rawLogClearBtn.disabled = false;
        }
      });
    }

    // Auto-Sync Model Prices buttons (Control Panel & Cost Analyzer Tab)
    async function triggerCostSync(btn, alertEl) {
      if (!btn) return;
      const origHtml = btn.innerHTML;
      btn.disabled = true;
      btn.innerHTML = '<span class="btn-icon">⏳</span> Syncing with LiteLLM...';

      if (alertEl) {
        alertEl.className = 'proxy-alert info';
        alertEl.textContent = 'Fetching latest model pricing from GitHub (BerriAI/litellm)...';
        alertEl.style.display = 'block';
      }

      try {
        const res = await TelemetryAPI.syncCosts();
        if (res.status === 'ok') {
          const msg = res.message || 'Cost sync completed.';
          if (alertEl) {
            alertEl.className = 'proxy-alert success';
            alertEl.textContent = `✅ ${msg}`;
            alertEl.style.display = 'block';
            setTimeout(() => {
              if (alertEl) alertEl.style.display = 'none';
            }, 8000);
          }
          await loadCosts();
          await refresh();
        } else {
          if (alertEl) {
            alertEl.className = 'proxy-alert error';
            alertEl.textContent = `❌ Sync failed: ${res.error || 'Unknown error'}`;
            alertEl.style.display = 'block';
          }
        }
      } catch (err) {
        if (alertEl) {
          alertEl.className = 'proxy-alert error';
          alertEl.textContent = `❌ Sync error: ${err.message}`;
          alertEl.style.display = 'block';
        }
      } finally {
        btn.disabled = false;
        btn.innerHTML = origHtml;
      }
    }

    const syncCostsBtnControlPanel = document.getElementById('syncCostsBtnControlPanel');
    const costSyncAlertControlPanel = document.getElementById('costSyncAlertControlPanel');
    if (syncCostsBtnControlPanel) {
      syncCostsBtnControlPanel.addEventListener('click', () => {
        triggerCostSync(syncCostsBtnControlPanel, costSyncAlertControlPanel);
      });
    }

    const syncCostsBtnCostsTab = document.getElementById('syncCostsBtnCostsTab');
    const costSyncAlertCostsTab = document.getElementById('costSyncAlertCostsTab');
    if (syncCostsBtnCostsTab) {
      syncCostsBtnCostsTab.addEventListener('click', () => {
        triggerCostSync(syncCostsBtnCostsTab, costSyncAlertCostsTab);
      });
    }
  }

  /**
   * Load Raw Payload Logging Status
   */
  async function loadRawLogStatus() {
    if (document.hidden) return;
    if (State.isRawLogStatusLoading) return;
    if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;

    State.isRawLogStatusLoading = true;
    try {
      const data = await TelemetryAPI.getRawLogStatus();
      UI.renderRawLogStatus(data);
    } catch (e) {
      if (!e.isThrottled) {
        console.warn('Failed to load raw log status', e);
      }
    } finally {
      State.isRawLogStatusLoading = false;
    }
  }

  /**
   * Start Live Proxy Gateway Status Heartbeat (Runs continuously when tab is visible)
   */
  function startProxyHeartbeat() {
    if (State.intervals.proxyStatus) return;
    State.intervals.proxyStatus = setInterval(() => {
      if (document.visibilityState !== 'visible' || document.hidden) return;
      if (TelemetryAPI.isRateLimited && TelemetryAPI.isRateLimited()) return;

      if (State.activeTab === 'controlPanelTab') {
        loadControlPanelBundle(false);
      } else {
        loadProxyStatus();
      }
    }, 7000);
  }

  function stopProxyHeartbeat() {
    if (State.intervals.proxyStatus) {
      clearInterval(State.intervals.proxyStatus);
      State.intervals.proxyStatus = null;
    }
  }

  /**
   * Start telemetry query interval polling loops (respects liveUpdatesEnabled toggle)
   */
  function startTelemetryIntervals() {
    stopTelemetryIntervals();
    if (!State.liveUpdatesEnabled) return;

    State.intervals.refresh = setInterval(syncLiveTail, State.refreshRateSeconds * 1000);
    State.intervals.crossCheck = setInterval(loadCrossCheck, 45000);
  }

  function stopTelemetryIntervals() {
    if (State.intervals.refresh) {
      clearInterval(State.intervals.refresh);
      State.intervals.refresh = null;
    }
    if (State.intervals.serverStatus) {
      clearInterval(State.intervals.serverStatus);
      State.intervals.serverStatus = null;
    }
    if (State.intervals.crossCheck) {
      clearInterval(State.intervals.crossCheck);
      State.intervals.crossCheck = null;
    }
  }

  /**
   * Start all interval loops
   */
  function startIntervals() {
    startProxyHeartbeat();
    startTelemetryIntervals();
  }

  /**
   * Stop all interval loops
   */
  function stopIntervals() {
    stopProxyHeartbeat();
    stopTelemetryIntervals();
    if (State.intervals.rawLogStatus) {
      clearInterval(State.intervals.rawLogStatus);
      State.intervals.rawLogStatus = null;
    }
    if (State.intervals.proxyLogs) {
      clearInterval(State.intervals.proxyLogs);
      State.intervals.proxyLogs = null;
    }
  }

  function getOnlineServerModels() {
    return (State.lastServerStatusData && Array.isArray(State.lastServerStatusData.models))
      ? State.lastServerStatusData.models
      : [];
  }

  function reconcileLiveNodesWithServer(serverStatusData) {
    State.lastServerStatusData = serverStatusData || null;
    const res = TelemetryLiveNodes.reconcileConfig(State.liveNodesConfig, serverStatusData);
    State.liveNodesConfig = res.config;
    if (res.stats && res.stats.pruned && res.stats.pruned.length > 0) {
      const seen = new Set(State.lastAutoPrunedNames);
      res.stats.pruned.forEach(name => {
        if (name && !seen.has(name)) {
          seen.add(name);
          State.lastAutoPrunedNames.push(name);
        }
      });
    }
    if (res.changed) {
      saveLiveNodesConfig();
    }
  }

  function getLiveOnlineNamesForActions() {
    return TelemetryLiveNodes.hasLiveSnapshot(State.lastServerStatusData)
      ? getOnlineServerModels().map(m => m.name)
      : null;
  }

  function saveLiveNodesConfig() {
    localStorage.setItem('telemetry_dashboard_live_nodes_config', JSON.stringify(State.liveNodesConfig));
  }

  function commitLiveNodesMutation(focusTarget = null) {
    saveLiveNodesConfig();
    rebuildLiveNodesEditList();
    if (focusTarget && focusTarget.modelName) {
      const container = document.getElementById('liveNodesListContainer');
      if (container) {
        const rows = container.querySelectorAll('.active-node-row');
        for (const row of rows) {
          if (row.dataset.modelName === focusTarget.modelName) {
            const btn = row.querySelector(`.${focusTarget.btnClass}`);
            if (btn && !btn.disabled) btn.focus();
            break;
          }
        }
      }
    }
    if (State.eInfraEnabled && State.lastServerStatusData) {
      UI.renderServerStatus(State.lastServerStatusData, State.liveNodesConfig);
    }
  }

  function setLiveNodesControlsDisabled(disabled) {
    ['liveNodesSearchInput', 'liveNodesShowAllBtn', 'liveNodesHideAllBtn', 'liveNodesDeprecateUncheckedBtn'].forEach(id => {
      const el = document.getElementById(id);
      if (el) el.disabled = Boolean(disabled);
    });
  }

  async function openLiveNodesModal() {
    const modal = document.getElementById('liveNodesModal');
    if (!modal) return;

    State.liveNodesSearchQuery = '';
    const searchInput = document.getElementById('liveNodesSearchInput');
    const searchClearBtn = document.getElementById('liveNodesSearchClearBtn');
    if (searchInput) searchInput.value = '';
    if (searchClearBtn) searchClearBtn.style.display = 'none';

    modal.classList.add('open');

    const container = document.getElementById('liveNodesListContainer');
    if (!container) return;

    if (!State.eInfraEnabled) {
      setLiveNodesControlsDisabled(false);
      if (State.liveNodesConfig && State.liveNodesConfig.length > 0) {
        rebuildLiveNodesEditList();
      } else {
        container.innerHTML = '<div style="color:var(--text-muted); text-align:center; padding: 20px;">e-INFRA live sync is toggled off. Please toggle Sync on in the sidebar first.</div>';
      }
      return;
    }

    setLiveNodesControlsDisabled(true);
    container.innerHTML = `
      <div style="display:flex; flex-direction:column; align-items:center; justify-content:center; padding: 30px; gap: 10px; color: var(--text-muted);">
        <div class="spinner"></div>
        <span>Syncing latest infrastructure nodes...</span>
      </div>
    `;

    try {
      await fetchAndSyncServerStatus();
    } catch (e) {
      console.error('Failed to sync nodes for edit list', e);
      if (State.liveNodesConfig && State.liveNodesConfig.length > 0) {
        rebuildLiveNodesEditList();
      } else {
        container.innerHTML = `<div class="tag tag-error" style="padding:10px; text-align:center;">Failed to sync online nodes: ${UI.escapeHtml(e.message)}</div>`;
      }
    } finally {
      setLiveNodesControlsDisabled(false);
      const depBtn = document.getElementById('liveNodesDeprecateUncheckedBtn');
      if (depBtn && State.liveNodesConfig) {
        const view = TelemetryLiveNodes.partitionForModal(State.liveNodesConfig, State.lastServerStatusData, State.liveNodesSearchQuery);
        depBtn.disabled = view.counts.uncheckedActive === 0;
      }
    }
  }

  function rebuildLiveNodesEditList() {
    const container = document.getElementById('liveNodesListContainer');
    if (!container) return;

    const scrollArea = document.getElementById('liveNodesScrollArea');
    const prevScrollTop = scrollArea ? scrollArea.scrollTop : 0;
    const onlineModels = getOnlineServerModels();

    if (onlineModels.length > 0 && State.liveNodesConfig === null) {
      reconcileLiveNodesWithServer(State.lastServerStatusData);
    }

    const config = State.liveNodesConfig || [];
    if (!config.length && !onlineModels.length) {
      container.innerHTML = '<div style="color:var(--text-muted); text-align:center; padding: 20px;">No active nodes fetched yet. Toggle Sync on to retrieve them.</div>';
      return;
    }

    const view = TelemetryLiveNodes.partitionForModal(config, State.lastServerStatusData, State.liveNodesSearchQuery);

    const statsEl = document.getElementById('liveNodesStatsText');
    if (statsEl) {
      statsEl.textContent = `${view.counts.visibleActive} visible · ${view.counts.totalActive} active` +
        (view.counts.totalArchived > 0 ? ` · ${view.counts.totalArchived} archived` : '');
    }

    const deprecateUncheckedBtn = document.getElementById('liveNodesDeprecateUncheckedBtn');
    if (deprecateUncheckedBtn) {
      deprecateUncheckedBtn.disabled = view.counts.uncheckedActive === 0;
      deprecateUncheckedBtn.textContent = view.counts.uncheckedActive > 0
        ? `Deprecate Unchecked (${view.counts.uncheckedActive})`
        : 'Deprecate Unchecked';
    }

    const pruneBanner = document.getElementById('liveNodesPruneBanner');
    if (pruneBanner) {
      const pruned = State.lastAutoPrunedNames;
      if (pruned.length > 0) {
        const preview = pruned.slice(0, 3).map(UI.escapeHtml).join(', ');
        const extra = pruned.length > 3 ? ` +${pruned.length - 3} more` : '';
        const fullTitle = UI.escapeHtml(pruned.join(', '));
        pruneBanner.style.display = 'flex';
        pruneBanner.innerHTML = `
          <span title="${fullTitle}">🧹 Auto-cleaned ${pruned.length} retired ${pruned.length === 1 ? 'model' : 'models'}: ${preview}${extra}</span>
          <button type="button" id="dismissPruneBannerBtn" class="btn-action btn-xs" style="padding:1px 6px; height:20px;">Dismiss</button>
        `;
      } else {
        pruneBanner.style.display = 'none';
      }
    }

    container.innerHTML = UI.renderLiveNodesModalHtml(view, {
      isSearchActive: Boolean((State.liveNodesSearchQuery || '').trim()),
      archivedOpen: State.liveNodesArchivedOpen
    });

    if (scrollArea) {
      scrollArea.scrollTop = prevScrollTop;
    }
  }

  return {
    init,
    refresh,
    loadServerStatus,
    loadCrossCheck,
    loadHealth,
    loadProxyStatus,
    loadProxyLogs,
    switchTab
  };
})();

// Document Ready Bootstrap
document.addEventListener('DOMContentLoaded', () => {
  App.init();
});
