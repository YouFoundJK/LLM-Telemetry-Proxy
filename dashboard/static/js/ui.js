/**
 * Telemetry Dashboard UI Module
 * Handles DOM rendering, formatting, and user interaction states.
 */

const UI = (() => {
  const _LiveNodes = typeof TelemetryLiveNodes !== 'undefined'
    ? TelemetryLiveNodes
    : (typeof require === 'function' ? require('./live_nodes.js') : null);
  
  // HTML sanitization helper
  function escapeHtml(str) {
    if (str === null || str === undefined) return '';
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#039;');
  }

  // Formatters
  function formatNum(n) {
    if (n === null || n === undefined) return '—';
    if (n >= 1e9) return (n/1e9).toFixed(2) + 'B';
    if (n >= 1e6) return (n/1e6).toFixed(2) + 'M';
    if (n >= 1e3) return (n/1e3).toFixed(1) + 'K';
    return n.toLocaleString('en-US');
  }

  function formatMs(ms) {
    if (ms === null || ms === undefined || ms === 0) return '—';
    if (ms >= 1000) return (ms/1000).toFixed(2) + 's';
    return ms.toFixed(0) + 'ms';
  }

  function formatTps(tps) {
    if (tps === null || tps === undefined || tps === 0 || isNaN(tps) || !isFinite(tps)) return '—';
    return tps.toFixed(1);
  }

  function getModelClass(model) {
    if (!model) return 'tag-other';
    const m = model.toLowerCase();
    if (m.includes('glm')) return 'tag-glm';
    if (m.includes('kimi')) return 'tag-kimi';
    if (m.includes('qwen')) return 'tag-qwen';
    if (m.includes('gemma')) return 'tag-gemma';
    if (m.includes('deepseek')) return 'tag-deepseek';
    if (m.includes('gpt')) return 'tag-gpt';
    return 'tag-other';
  }

  // Timezone-safe formatting (preserves seconds + milliseconds for accurate live-tail bounds)
  function toLocalISOString(date) {
    const tzOffset = date.getTimezoneOffset() * 60000;
    return new Date(date.getTime() - tzOffset).toISOString().slice(0, 23);
  }

  function formatShortTime(ts) {
    const d = new Date(ts);
    return d.toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
  }

  function formatShortDate(ts) {
    const d = new Date(ts);
    return d.toLocaleDateString([], { month: 'short', day: 'numeric' }) + ' ' + 
           d.toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit' });
  }

  /**
   * Render Top Summary Stat Cards
   */
  function renderSummary(summaryData) {
    const el = document.getElementById('summaryBar');
    if (!el) return;

    const s = summaryData || {};
    const calls = s.calls || 0;
    const input = s.total_input || 0;
    const output = s.total_output || 0;
    const errors = s.errors || 0;
    const avgTtfb = s.avg_ttfb || 0;
    const avgRtt = s.avg_rtt || 0;
    const avgTps = s.avg_tps || 0;

    const errorRate = calls ? ((errors / calls) * 100) : 0;
    const avgInput = calls ? (input / calls) : 0;
    const avgOutput = calls ? (output / calls) : 0;

    const cards = [
      { 
        label: 'Total Calls', 
        value: formatNum(calls), 
        sub: errors ? `${errors} failed` : 'No errors', 
        cls: errors ? 'red' : 'green',
        tooltip: `Exact total: ${calls.toLocaleString('en-US')} calls\nErrors: ${errors.toLocaleString('en-US')} failed`
      },
      { 
        label: 'Input Tokens', 
        value: formatNum(input), 
        sub: `Avg: ${formatNum(Math.round(avgInput))} / call`, 
        cls: 'accent',
        tooltip: `Exact total: ${input.toLocaleString('en-US')} tokens\nExact average: ${avgInput.toLocaleString('en-US', {maximumFractionDigits: 2})} tokens per call`
      },
      { 
        label: 'Output Tokens', 
        value: formatNum(output), 
        sub: `Avg: ${formatNum(Math.round(avgOutput))} / call`, 
        cls: 'accent',
        tooltip: `Exact total: ${output.toLocaleString('en-US')} tokens\nExact average: ${avgOutput.toLocaleString('en-US', {maximumFractionDigits: 2})} tokens per call`
      },
      { 
        label: 'Avg TTFB', 
        value: formatMs(avgTtfb), 
        sub: 'Time to first byte', 
        cls: avgTtfb > 3000 ? 'orange' : 'green',
        tooltip: `Exact average: ${avgTtfb.toFixed(2)} ms`
      },
      { 
        label: 'Avg RTT (Latency)', 
        value: formatMs(avgRtt), 
        sub: 'Round-trip duration', 
        cls: avgRtt > 8000 ? 'red' : avgRtt > 3000 ? 'orange' : 'green',
        tooltip: `Exact average: ${avgRtt.toFixed(2)} ms`
      },
      { 
        label: 'Avg Throughput', 
        value: formatTps(avgTps), 
        sub: 'Tokens per second', 
        cls: avgTps > 40 ? 'green' : avgTps > 15 ? 'accent' : 'red',
        tooltip: `Exact average: ${avgTps.toFixed(2)} tokens/sec`
      },
      { 
        label: 'Error Rate', 
        value: errorRate.toFixed(1) + '%', 
        sub: errors ? `${errors} requests failed` : 'All requests OK', 
        cls: errorRate > 5 ? 'red' : errorRate > 0 ? 'orange' : 'green',
        tooltip: `Exact failure rate: ${(calls ? (errors / calls * 100) : 0).toFixed(4)}%\n(${errors} errors out of ${calls} calls)`
      },
    ];

    el.innerHTML = cards.map(c => `
      <div class="stat-card ${c.cls}" title="${c.tooltip || ''}">
        <div class="label">${c.label}</div>
        <div class="value ${c.cls}">${c.value}</div>
        <div class="subtext">${c.sub}</div>
      </div>
    `).join('');
  }

  /**
   * Render Live e-INFRA Model Nodes
   */
  function renderServerStatus(data, liveNodesConfig = null) {
    const el = document.getElementById('serverStatus');
    if (!el) return;

    const allModels = (data && data.models) || [];
    const models = _LiveNodes
      ? _LiveNodes.getVisibleOnlineModels(allModels, liveNodesConfig)
      : allModels;
    
    if (!models.length) {
      const emptyMsg = allModels.length === 0
        ? 'No upstream e-INFRA nodes are currently online.'
        : `All ${allModels.length} online nodes are hidden or deprecated. Click Edit to customize.`;
      el.innerHTML = `<div class="loading-overlay" style="position:static; padding:20px; color:var(--text-dim); text-align:center;">${emptyMsg}</div>`;
      return;
    }

    el.innerHTML = models.map(m => {
      const runningVal = m.running || 0;
      const loadColor = runningVal > 8 ? 'var(--red)' : runningVal > 4 ? 'var(--orange)' : 'var(--green)';
      
      const kvPct = ((m.kv_cache || 0) * 100).toFixed(0);
      const kvColor = (m.kv_cache || 0) > 0.8 ? 'var(--red)' : (m.kv_cache || 0) > 0.5 ? 'var(--orange)' : 'var(--green)';

      const nameColor = TelemetryCharts.getModelColor(m.name);
      const safeName = escapeHtml(m.name);

      return `
        <div class="server-node-card">
          <div class="node-name" style="color: ${nameColor}; border-bottom: 1px solid rgba(255,255,255,0.05); padding-bottom: 6px; margin-bottom: 8px;" title="${safeName}">
            ${safeName}
          </div>
          <div class="metric-row">
            <span class="metric-label">Running Requests</span>
            <span class="metric-val" style="color: ${loadColor}">${runningVal}</span>
          </div>
          <div class="metric-row">
            <span class="metric-label">Waiting in Queue</span>
            <span class="metric-val">${m.waiting || 0}</span>
          </div>
          <div class="metric-row">
            <span class="metric-label">Throughput</span>
            <span class="metric-val">${formatTps(m.tokens_per_s)} tok/s</span>
          </div>
          <div class="metric-row" style="margin-top: 8px;">
            <span class="metric-label">KV Cache Allocation</span>
            <span class="metric-val" style="color: ${kvColor}">${kvPct}%</span>
          </div>
          <div class="progress-bar-bg">
            <div class="progress-bar-fill" style="width: ${kvPct}%; background: ${kvColor}"></div>
          </div>
        </div>
      `;
    }).join('');
  }

  function _formatOfflineTimestamp(ms) {
    if (!ms || !Number.isFinite(ms)) return 'Offline';
    try {
      return `Last online: ${new Date(ms).toLocaleString()}`;
    } catch (e) {
      return 'Offline';
    }
  }

  /**
   * Render pure HTML for the Customize Live Model Nodes modal list (active + archived drawer).
   */
  function renderLiveNodesModalHtml(view, options = {}) {
    const isSearchActive = Boolean(options.isSearchActive);
    const archivedOpen = Boolean(options.archivedOpen);
    let html = '';

    if (!view.active || view.active.length === 0) {
      html += `<div style="color:var(--text-muted); text-align:center; padding: 14px; font-size: 12px;">${
        isSearchActive ? 'No active models match your filter.' : 'No active models.'
      }</div>`;
    } else {
      html += view.active.map((node, idx) => {
        const safeName = escapeHtml(node.name);
        const clsName = getModelClass(node.name);
        const hiddenClass = node.visible ? '' : ' is-hidden';
        const newBadge = node.isNew ? '<span class="node-badge-new" title="Recently launched model">NEW</span>' : '';
        return `
          <div class="node-edit-item active-node-row${hiddenClass}" data-model-name="${safeName}" draggable="${!isSearchActive}">
            <span class="node-drag-handle ${isSearchActive ? 'disabled' : ''}" title="${isSearchActive ? 'Clear filter to drag-reorder' : 'Drag to reorder'}">⋮⋮</span>
            <input type="checkbox" id="chk_active_${idx}" ${node.visible ? 'checked' : ''}>
            <label class="node-name-label" for="chk_active_${idx}">
              <span class="tag ${clsName}">${safeName}</span>
              ${newBadge}
            </label>
            <div class="node-order-actions">
              <button type="button" class="btn-order btn-top" ${node.isFirstActive ? 'disabled' : ''} title="Move to Top">⤒</button>
              <button type="button" class="btn-order btn-up" ${(node.isFirstActive || isSearchActive) ? 'disabled' : ''} title="Move Up">▲</button>
              <button type="button" class="btn-order btn-down" ${(node.isLastActive || isSearchActive) ? 'disabled' : ''} title="Move Down">▼</button>
              <button type="button" class="btn-order btn-deprecate" title="Deprecate model (move to archived)">⊘</button>
            </div>
          </div>
        `;
      }).join('');
    }

    if (view.counts && view.counts.totalArchived > 0) {
      const autoExpand = view.counts.totalActive === 0 && view.counts.totalArchived > 0;
      const isOpen = archivedOpen || autoExpand || (isSearchActive && view.archived.length > 0);
      const summaryLabel = isSearchActive
        ? `Deprecated & Offline (${view.archived.length} of ${view.counts.totalArchived})`
        : `Deprecated & Offline (${view.counts.totalArchived})`;
      const purgeBarHtml = view.counts.offlineArchived > 0
        ? `<div class="nodes-archived-actions"><button type="button" id="purgeOfflineNodesBtn" class="btn-action btn-xs">Purge Offline (${view.counts.offlineArchived})</button></div>`
        : '';

      const archivedRowsHtml = view.archived.length === 0
        ? '<div style="color:var(--text-muted); text-align:center; padding: 10px; font-size: 12px;">No archived or offline models match your filter.</div>'
        : view.archived.map(node => {
            const safeName = escapeHtml(node.name);
            const clsName = getModelClass(node.name);
            const statusText = node.statusKind === 'offline'
              ? 'OFFLINE'
              : (node.statusKind === 'deprecated_offline' ? 'DEPRECATED · OFFLINE' : 'DEPRECATED');
            const statusClass = !node.isOnline ? 'node-badge-status offline' : 'node-badge-status';
            const statusTitle = node.isOnline ? 'Manually deprecated' : escapeHtml(_formatOfflineTimestamp(node.lastOnlineAt));
            const restoreBtn = node.deprecated
              ? `<button type="button" class="btn-action btn-xs btn-restore-node" title="${node.isOnline ? 'Restore to top of Active list' : 'Clear deprecated flag so model restores when online'}">${node.isOnline ? 'Restore' : 'Undeprecate'}</button>`
              : '';
            const removeBtn = !node.isOnline
              ? `<button type="button" class="btn-action btn-xs btn-remove-node" title="Remove offline model from saved list">Remove</button>`
              : '';

            return `
              <div class="node-edit-item archived archived-node-row" data-model-name="${safeName}">
                <div class="node-name-label" style="cursor:default;">
                  <span class="tag ${clsName}">${safeName}</span>
                  <span class="${statusClass}" title="${statusTitle}">${statusText}</span>
                </div>
                <div class="node-order-actions">
                  ${restoreBtn}
                  ${removeBtn}
                </div>
              </div>
            `;
          }).join('');

      html += `
        <details class="nodes-archived-drawer" id="liveNodesArchivedDrawer" ${isOpen ? 'open' : ''}>
          <summary class="nodes-archived-summary">
            <span><span class="nodes-archived-caret">▸</span>${summaryLabel}</span>
          </summary>
          <div class="nodes-archived-list">
            ${purgeBarHtml}
            ${archivedRowsHtml}
          </div>
        </details>
      `;
    }

    return html;
  }

  /**
   * Render Cross-Check Comparison & Warning Banner
   */
  function renderCrossCheck(data) {
    const el = document.getElementById('crossCheckSection');
    if (!el) return;

    const proxyStats = data.proxy_stats;
    const breakdown = data.proxy_breakdown || [];
    const s = data.summary;

    let html = '';

    if (proxyStats && proxyStats.total_calls !== null) {
      const loggedCalls = s ? s.calls : 0;
      const proxyTotal = proxyStats.total_calls || 0;
      const proxyErrors = proxyStats.total_errors || 0;
      const matchPctVal = proxyTotal > 0 ? ((proxyStats.logged_calls || 0) / proxyTotal * 100) : 0;
      const matchPct = proxyTotal > 0 ? matchPctVal.toFixed(1) : '0.0';

      // Discrepancy warning banner if match rate is low
      if (proxyTotal > 10 && matchPctVal < 90.0) {
        html += `
          <div class="warning-banner">
            <svg width="20" height="20" fill="currentColor" viewBox="0 0 16 16">
              <path d="M7.938 2.016A.13.13 0 0 1 8.002 2a.13.13 0 0 1 .063.016.146.146 0 0 1 .054.057l6.857 11.667c.036.06.035.124.002.183a.163.163 0 0 1-.054.06.116.116 0 0 1-.066.017H1.146a.115.115 0 0 1-.066-.017.163.163 0 0 1-.054-.06.176.176 0 0 1 .002-.183L7.884 2.073a.147.147 0 0 1 .054-.057zm1.044-.45a1.13 1.13 0 0 0-1.96 0L.165 13.233c-.457.778.091 1.767.98 1.767h13.713c.889 0 1.438-.99.98-1.767L8.982 1.566z"/>
              <path d="M7.002 12a1 1 0 1 1 2 0 1 1 0 0 1-2 0zM7.1 5.995a.905.905 0 1 1 1.8 0l-.35 3.507a.552.552 0 0 1-1.1 0L7.1 5.995z"/>
            </svg>
            <div>
              <strong>Low Cross-check Logging Rate (${matchPct}%):</strong> There is a significant discrepancy between total proxy connections and logged inference calls. This could indicate model list requests, aborts, or system errors on the API side.
            </div>
          </div>
        `;
      }

      html += `
        <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 24px;">
          <div>
            <h3 style="font-size:12px; text-transform:uppercase; color:var(--text-muted); margin-bottom:12px;">Global Statistics</h3>
            <table style="width:100%;">
              <thead>
                <tr>
                  <th>Metric Name</th>
                  <th class="num">Count</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td>Proxy total connections (raw requests)</td>
                  <td class="num"><b>${proxyTotal}</b></td>
                </tr>
                <tr>
                  <td>  └ Logged inference calls (api_calls)</td>
                  <td class="num">${proxyStats.logged_calls || 0}</td>
                </tr>
                <tr>
                  <td>  └ Filtered requests (model_list, properties, metadata)</td>
                  <td class="num">${proxyStats.unlogged_calls || 0}</td>
                </tr>
                <tr>
                  <td>  └ Proxy failure states</td>
                  <td class="num" style="color:var(--red)">${proxyErrors}</td>
                </tr>
                <tr>
                  <td>Database synchronization rate</td>
                  <td class="num" style="font-weight:600; color:${matchPctVal > 95 ? 'var(--green)' : matchPctVal > 80 ? 'var(--orange)' : 'var(--red)'}">
                    ${matchPct}%
                  </td>
                </tr>
                <tr>
                  <td>Proxy tracking start timestamp</td>
                  <td>${proxyStats.started_at ? formatShortDate(proxyStats.started_at) : '—'}</td>
                </tr>
              </tbody>
            </table>
          </div>
      `;
    } else {
      html += '<div class="loading-overlay">No proxy_calls logs available. Enable logging on the main proxy and restart.</div>';
    }

    if (breakdown.length) {
      html += `
        <div>
          <h3 style="font-size:12px; text-transform:uppercase; color:var(--text-muted); margin-bottom:12px;">Breakdown by Call Type</h3>
          <table style="width:100%;">
            <thead>
              <tr>
                <th>Call Type</th>
                <th class="num">Total Requests</th>
                <th class="num">Logged</th>
                <th class="num">Errors</th>
              </tr>
            </thead>
            <tbody>
              ${breakdown.map(b => `
                <tr>
                  <td><span class="tag tag-other">${b.call_type || 'unclassified'}</span></td>
                  <td class="num">${formatNum(b.calls)}</td>
                  <td class="num">${b.logged || 0}</td>
                  <td class="num" style="color:${b.errors > 0 ? 'var(--red)' : 'inherit'}">${b.errors || 0}</td>
                </tr>
              `).join('')}
            </tbody>
          </table>
        </div>
      </div>`;
    } else {
      html += '</div>';
    }

    el.innerHTML = html;
  }

  /**
   * Render System Diagnostics (legacy / no-op)
   */
  function renderHealth(health) {
    const el = document.getElementById('diagnosticsPanel');
    if (!el) return;
    el.innerHTML = '';
  }

  /**
   * Render Recent Calls Table
   */
  function renderCallsTable(calls, sortCol, sortDir) {
    const tbody = document.querySelector('#callsTable tbody');
    if (!tbody) return;

    if (!calls || !calls.length) {
      tbody.innerHTML = '<tr><td colspan="12" class="loading" style="text-align:center;">No recent telemetry entries match current filters.</td></tr>';
      return;
    }

    // Sort calls data array on client side for immediate interaction
    const sorted = [...calls].sort((a, b) => {
      const av = a[sortCol];
      const bv = b[sortCol];
      const aEmpty = av === null || av === undefined || av === '';
      const bEmpty = bv === null || bv === undefined || bv === '';
      if (aEmpty && bEmpty) return 0;
      if (aEmpty) return sortDir === 'asc' ? -1 : 1;
      if (bEmpty) return sortDir === 'asc' ? 1 : -1;

      if (typeof av === 'number' && typeof bv === 'number') {
        return sortDir === 'asc' ? av - bv : bv - av;
      }
      return sortDir === 'asc' ? String(av).localeCompare(String(bv)) : String(bv).localeCompare(String(av));
    });

    const httpStatusMap = {
      400: 'HTTP 400 Bad Request',
      401: 'HTTP 401 Unauthorized',
      403: 'HTTP 403 Forbidden',
      404: 'HTTP 404 Not Found',
      408: 'HTTP 408 Request Timeout',
      429: 'HTTP 429 Rate Limit Exceeded',
      500: 'HTTP 500 Internal Server Error',
      502: 'HTTP 502 Bad Gateway',
      503: 'HTTP 503 Service Unavailable',
      504: 'HTTP 504 Gateway Timeout'
    };

    tbody.innerHTML = sorted.slice(0, 500).map(c => {
      const isErr = Boolean(c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300)));
      const errorMsg = c.error || (isErr && c.status_code ? (httpStatusMap[c.status_code] || `HTTP ${c.status_code}`) : (isErr ? 'Error' : ''));
      const statusTagClass = isErr ? 'tag-error' : (c.status_code >= 200 && c.status_code < 300) ? 'tag-success' : 'tag-warning';
      const statusText = c.status_code || (isErr ? 'ERR' : '?');

      const routeName = c.route_name || '';

      let errorCellHtml = '';
      if (isErr) {
        const displayRoute = routeName || 'Unknown Route (Unassigned)';
        let hoverDetails = `📍 Route / Provider: ${displayRoute}\n⚠️ HTTP Status: ${statusText}\n💬 Error Details: ${errorMsg}`;
        if (c.status_code === 401 || (errorMsg && errorMsg.toLowerCase().includes('missing auth'))) {
          hoverDetails += `\n\n💡 DIAGNOSIS: The target provider (${displayRoute}) rejected the call because no valid Authorization header was provided by the client application. Ensure your client app passes its API key (e.g. Bearer token).`;
        }
        
        errorCellHtml = `
          <div class="error-cell-wrapper" title="${escapeHtml(hoverDetails)}">
            <span class="error-text-detail">${escapeHtml(errorMsg)}</span>
          </div>
        `;
      } else {
        errorCellHtml = '<span style="color:var(--text-dim); font-size:11px;">—</span>';
      }

      const routeCellHtml = routeName
        ? `<span class="tag tag-provider ${isErr ? 'tag-provider-err' : 'tag-provider-success'}" title="${escapeHtml(routeName)}">${escapeHtml(routeName)}</span>`
        : `<span class="tag tag-provider tag-provider-neutral" title="Route Unassigned / Unknown">—</span>`;

      const cnt = (c.calls_count !== undefined && c.calls_count !== null) ? c.calls_count : 1;
      const rollupBadge = cnt > 1
        ? ` <span class="tag tag-other" style="font-size:10px; padding:1px 5px;" title="30-day rollup bucket (${cnt.toLocaleString('en-US')} calls)">📦 ×${formatNum(cnt)}</span>`
        : '';

      const serverLoadText = (c.server_running !== null && c.server_running !== undefined)
        ? (Number.isInteger(c.server_running) ? String(c.server_running) : Number(c.server_running).toFixed(1))
        : '—';

      return `
      <tr>
        <td>${formatShortDate(c.timestamp)}${rollupBadge}</td>
        <td><span class="tag ${getModelClass(c.model)}">${c.model || 'System / Non-Inference'}</span></td>
        <td><span class="tag tag-other">${c.call_type || 'chat'}</span></td>
        <td>${routeCellHtml}</td>
        <td class="num">${formatNum(c.input_tokens)}</td>
        <td class="num">${formatNum(c.output_tokens)}</td>
        <td class="num">${formatMs(c.ttfb_ms)}</td>
        <td class="num">${formatMs(c.total_ms)}</td>
        <td class="num">${formatTps(c.tokens_per_s)}</td>
        <td class="num">${serverLoadText}</td>
        <td>
          <span class="tag ${statusTagClass}">
            ${statusText}
          </span>
        </td>
        <td>
          ${errorCellHtml}
        </td>
      </tr>
    `}).join('');
  }

  /**
   * Render Per-Model Summary Table
   */
  function renderModelTable(data, currentGroupBy, rawCalls) {
    const tbody = document.querySelector('#modelTable tbody');
    if (!tbody) return;

    const isModelGroup = (currentGroupBy === 'model');

    // If server grouped by model, render server stats
    if (isModelGroup && data.groups) {
      const groups = [...data.groups].filter(g => (g.calls || 0) > 0).sort((a, b) => (b.total_input || 0) - (a.total_input || 0));
      tbody.innerHTML = groups.map(g => `
        <tr>
          <td><span class="tag ${getModelClass(g.model)}">${g.model || 'System / Non-Inference'}</span></td>
          <td class="num">${formatNum(g.calls)}</td>
          <td class="num">${formatNum(g.total_input)}</td>
          <td class="num">${formatNum(g.total_output)}</td>
          <td class="num">${formatMs(g.avg_ttfb)}</td>
          <td class="num">${formatMs(g.max_ttfb)}</td>
          <td class="num">${formatMs(g.avg_rtt)}</td>
          <td class="num">${formatMs(g.max_rtt)}</td>
          <td class="num">${formatTps(g.avg_tps)}</td>
          <td class="num">${g.avg_load !== null && g.avg_load !== undefined ? Number(g.avg_load).toFixed(1) : '—'}</td>
          <td class="num">
            <span class="tag ${g.errors ? 'tag-error' : 'tag-success'}">
              ${g.errors || '0'}
            </span>
          </td>
        </tr>
      `).join('');
      return;
    }

    // Otherwise, compute client-side model aggregation using resolved raw calls
    const calls = rawCalls || data.calls || [];
    const byModel = {};
    
    calls.forEach(c => {
      const m = c.model || 'System / Non-Inference';
      if (!byModel[m]) {
        byModel[m] = {
          calls: 0,
          input: 0,
          output: 0,
          ttfbSum: 0,
          ttfbCount: 0,
          maxTtfb: 0,
          rttSum: 0,
          rttCount: 0,
          maxRtt: 0,
          tpsOutput: 0,
          tpsTotalMs: 0,
          loadSum: 0,
          loadCount: 0,
          errors: 0
        };
      }
      const b = byModel[m];
      const cnt = c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1;
      b.calls += cnt;
      b.input += (c.input_tokens || 0);
      b.output += (c.output_tokens || 0);

      if (c.ttfb_ms !== null && c.ttfb_ms !== undefined) {
        b.ttfbSum += c.ttfb_ms * cnt;
        b.ttfbCount += cnt;
        if (c.ttfb_ms > b.maxTtfb) b.maxTtfb = c.ttfb_ms;
      }
      if (c.total_ms !== null && c.total_ms !== undefined) {
        b.rttSum += c.total_ms * cnt;
        b.rttCount += cnt;
        if (c.total_ms > b.maxRtt) b.maxRtt = c.total_ms;
      }
      if ((c.output_tokens || 0) > 0 && (c.total_ms || 0) > 0) {
        b.tpsOutput += (c.output_tokens || 0);
        b.tpsTotalMs += (c.total_ms || 0) * cnt;
      }
      if (c.server_running !== null && c.server_running !== undefined) {
        b.loadSum += c.server_running * cnt;
        b.loadCount += cnt;
      }
      if (c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300))) b.errors += cnt;
    });

    tbody.innerHTML = Object.entries(byModel)
      .filter(([m, b]) => b.calls > 0)
      .sort((a, b) => (b[1].input || 0) - (a[1].input || 0))
      .map(([m, b]) => {
        const avgTtfb = b.ttfbCount > 0 ? (b.ttfbSum / b.ttfbCount) : 0;
        const avgRtt = b.rttCount > 0 ? (b.rttSum / b.rttCount) : 0;
        const avgTps = b.tpsTotalMs > 0 ? (b.tpsOutput / (b.tpsTotalMs / 1000)) : 0;
        const avgLoad = b.loadCount > 0 ? (b.loadSum / b.loadCount) : 0;

        return `
          <tr>
            <td><span class="tag ${getModelClass(m)}">${m}</span></td>
            <td class="num">${formatNum(b.calls)}</td>
            <td class="num">${formatNum(b.input)}</td>
            <td class="num">${formatNum(b.output)}</td>
            <td class="num">${formatMs(avgTtfb)}</td>
            <td class="num">${formatMs(b.maxTtfb)}</td>
            <td class="num">${formatMs(avgRtt)}</td>
            <td class="num">${formatMs(b.maxRtt)}</td>
            <td class="num">${formatTps(avgTps)}</td>
            <td class="num">${b.loadCount > 0 ? avgLoad.toFixed(1) : '—'}</td>
            <td class="num">
              <span class="tag ${b.errors ? 'tag-error' : 'tag-success'}">
                ${b.errors || '0'}
              </span>
            </td>
          </tr>
        `;
      }).join('');
  }

  /**
   * Render Aggregated Time Series & Type Tables (Fixes broken Group By views)
   */
  function renderGroupedTable(groups, type) {
    const tableContainer = document.getElementById('groupedTableContainer');
    if (!tableContainer) return;

    if (!groups || !groups.length) {
      tableContainer.innerHTML = '<div class="loading-overlay">No grouped data found for this selection.</div>';
      return;
    }

    let html = '';

    if (type === 'hour' || type === 'day') {
      const timeLabel = type === 'hour' ? 'Hour Timestamp' : 'Day Date';
      html = `
        <table style="width:100%;">
          <thead>
            <tr>
              <th>${timeLabel}</th>
              <th class="num">Calls</th>
              <th class="num">Total Input</th>
              <th class="num">Total Output</th>
              <th class="num">Avg TTFB</th>
              <th class="num">Avg RTT</th>
              <th class="num">Avg Throughput</th>
              <th class="num">Avg Server Load</th>
              <th class="num">Errors</th>
            </tr>
          </thead>
          <tbody>
            ${groups.map(g => {
              const timeVal = g.hour || g.day || '?';
              const formattedTime = type === 'hour' ? formatShortDate(timeVal) : timeVal;
              return `
                <tr>
                  <td><b>${formattedTime}</b></td>
                  <td class="num">${formatNum(g.calls)}</td>
                  <td class="num">${formatNum(g.total_input)}</td>
                  <td class="num">${formatNum(g.total_output)}</td>
                  <td class="num">${formatMs(g.avg_ttfb)}</td>
                  <td class="num">${formatMs(g.avg_rtt)}</td>
                  <td class="num">${formatTps(g.avg_tps)}</td>
                  <td class="num">${g.avg_load !== null && g.avg_load !== undefined ? Number(g.avg_load).toFixed(1) : '—'}</td>
                  <td class="num">
                    <span class="tag ${g.errors ? 'tag-error' : 'tag-success'}">
                      ${g.errors || '0'}
                    </span>
                  </td>
                </tr>
              `;
            }).join('')}
          </tbody>
        </table>
      `;
    } else if (type === 'call_type') {
      html = `
        <table style="width:100%;">
          <thead>
            <tr>
              <th>Call Type</th>
              <th class="num">Total Calls</th>
              <th class="num">Total Input</th>
              <th class="num">Total Output</th>
              <th class="num">Avg RTT</th>
            </tr>
          </thead>
          <tbody>
            ${groups.map(g => `
              <tr>
                <td><span class="tag tag-other">${g.call_type || 'unclassified'}</span></td>
                <td class="num">${formatNum(g.calls)}</td>
                <td class="num">${formatNum(g.total_input)}</td>
                <td class="num">${formatNum(g.total_output)}</td>
                <td class="num">${formatMs(g.avg_rtt)}</td>
              </tr>
            `).join('')}
          </tbody>
        </table>
      `;
    } else if (type === 'model') {
      // Re-use model table structure, but print it in the grouped section
      html = `
        <table style="width:100%;">
          <thead>
            <tr>
              <th>Model</th>
              <th class="num">Calls</th>
              <th class="num">Input Tok</th>
              <th class="num">Output Tok</th>
              <th class="num">Avg TTFB</th>
              <th class="num">Max TTFB</th>
              <th class="num">Avg RTT</th>
              <th class="num">Max RTT</th>
              <th class="num">Avg tok/s</th>
              <th class="num">Avg Load</th>
              <th class="num">Errors</th>
            </tr>
          </thead>
          <tbody>
            ${groups.map(g => `
              <tr>
                <td><span class="tag ${getModelClass(g.model)}">${g.model || 'unknown'}</span></td>
                <td class="num">${formatNum(g.calls)}</td>
                <td class="num">${formatNum(g.total_input)}</td>
                <td class="num">${formatNum(g.total_output)}</td>
                <td class="num">${formatMs(g.avg_ttfb)}</td>
                <td class="num">${formatMs(g.max_ttfb)}</td>
                <td class="num">${formatMs(g.avg_rtt)}</td>
                <td class="num">${formatMs(g.max_rtt)}</td>
                <td class="num">${formatTps(g.avg_tps)}</td>
                <td class="num">${g.avg_load !== null && g.avg_load !== undefined ? Number(g.avg_load).toFixed(1) : '—'}</td>
                <td class="num">
                  <span class="tag ${g.errors ? 'tag-error' : 'tag-success'}">
                    ${g.errors || '0'}
                  </span>
                </td>
              </tr>
            `).join('')}
          </tbody>
        </table>
      `;
    }

    tableContainer.innerHTML = html;
  }

  /**
   * Bind single-listener open/close toggle for a custom multi-select dropdown wrapper.
   */
  function bindDropdownToggle(wrapperId, triggerId) {
    const trigger = document.getElementById(triggerId);
    const wrapper = document.getElementById(wrapperId);
    if (!trigger || !wrapper || trigger._hasDropdownToggle) return;

    trigger._hasDropdownToggle = true;
    trigger.addEventListener('click', (e) => {
      e.stopPropagation();
      const willOpen = !wrapper.classList.contains('open');
      document.querySelectorAll('.custom-select-wrapper.open').forEach(el => {
        if (el !== wrapper) el.classList.remove('open');
      });
      wrapper.classList.toggle('open', willOpen);
    });

    document.addEventListener('click', (e) => {
      if (!wrapper.contains(e.target)) {
        wrapper.classList.remove('open');
      }
    });
  }

  /**
   * Shared Multi-Select Checkbox Dropdown Controller.
   * Keeps `selectedState` strictly synchronized on every click (`null` = All / unfiltered).
   */
  function setupMultiSelectDropdown({
    wrapperId,
    triggerId,
    dropdownId,
    allLabel,
    selectAllBtnId,
    selectAllChkId,
    optionClass,
    dataAttr,
    idPrefix,
    singular,
    plural,
    showSingleItemName = false,
    emptyText = '',
    sortItems = (arr) => [...arr].sort(),
    renderLabel,
    items,
    onSelectionChange,
    initialSelected = null
  }) {
    const trigger = document.getElementById(triggerId);
    const dropdown = document.getElementById(dropdownId);
    const wrapper = document.getElementById(wrapperId);
    if (!trigger || !dropdown || !wrapper) return null;

    bindDropdownToggle(wrapperId, triggerId);

    const normalizeItems = (arr) => sortItems([...new Set((arr || []).filter(Boolean))]);
    let currentItems = normalizeItems(items);

    // If initialSelected is provided while items haven't loaded yet, defer pruning until first non-empty updateItems().
    let pendingInitial = null;
    let selectedState = null;
    if (Array.isArray(initialSelected) && initialSelected.length > 0) {
      if (currentItems.length === 0) {
        pendingInitial = [...initialSelected];
      } else {
        const valid = initialSelected.filter(v => currentItems.includes(v));
        selectedState = (valid.length > 0 && valid.length < currentItems.length) ? valid : null;
      }
    }

    function getSelectedValues() {
      const checkedInputs = dropdown.querySelectorAll(`.${optionClass} input[type="checkbox"]:checked`);
      return Array.from(checkedInputs).map(i => i.value);
    }

    function getActiveSelection() {
      const itemChecks = dropdown.querySelectorAll(`.${optionClass} input[type="checkbox"]`);
      const checked = getSelectedValues();
      if (itemChecks.length === 0 || checked.length === 0 || checked.length === itemChecks.length) {
        return [];
      }
      return checked;
    }

    function rebuild() {
      const checkAllDefault = (selectedState === null);

      let optionsHtml = `
        <div class="custom-option select-all-btn" id="${selectAllBtnId}">
          <input type="checkbox" id="${selectAllChkId}">
          <span>${escapeHtml(allLabel)}</span>
        </div>
      `;

      if (currentItems.length === 0 && emptyText) {
        optionsHtml += `<div class="custom-option" style="color: var(--text-dim); cursor: default; padding: 8px 12px;">${escapeHtml(emptyText)}</div>`;
      } else {
        optionsHtml += currentItems.map((val, idx) => {
          const isChecked = (checkAllDefault || (Array.isArray(selectedState) && selectedState.includes(val))) ? 'checked' : '';
          const escVal = escapeHtml(val);
          return `
            <div class="custom-option ${optionClass}" ${dataAttr}="${escVal}">
              <input type="checkbox" id="${idPrefix}_${idx}" value="${escVal}" ${isChecked}>
              ${renderLabel(val)}
            </div>
          `;
        }).join('');
      }

      dropdown.innerHTML = optionsHtml;

      const checkAll = document.getElementById(selectAllChkId);
      const itemChecks = dropdown.querySelectorAll(`.${optionClass} input[type="checkbox"]`);

      function updateTriggerText() {
        const checkedOptions = Array.from(itemChecks).filter(i => i.checked);
        if (checkedOptions.length === 0 || checkedOptions.length === itemChecks.length) {
          trigger.textContent = allLabel;
          if (checkAll) checkAll.checked = (itemChecks.length > 0 && checkedOptions.length === itemChecks.length);
        } else if (showSingleItemName && checkedOptions.length === 1) {
          trigger.textContent = checkedOptions[0].value;
          if (checkAll) checkAll.checked = false;
        } else {
          trigger.textContent = `${checkedOptions.length} ${checkedOptions.length > 1 ? plural : singular}`;
          if (checkAll) checkAll.checked = false;
        }
        trigger.title = trigger.textContent;
      }

      dropdown.querySelectorAll('.custom-option').forEach(opt => {
        if (!opt.querySelector('input[type="checkbox"]')) return;
        opt.addEventListener('click', (e) => {
          e.stopPropagation();
          const chk = opt.querySelector('input[type="checkbox"]');
          if (e.target !== chk) {
            chk.checked = !chk.checked;
          }
          if (opt.id === selectAllBtnId) {
            itemChecks.forEach(i => { i.checked = chk.checked; });
          }

          const checked = getSelectedValues();
          selectedState = (checked.length === 0 || checked.length === itemChecks.length) ? null : checked;
          pendingInitial = null;

          updateTriggerText();
          if (typeof onSelectionChange === 'function') {
            onSelectionChange(getActiveSelection());
          }
        });
      });

      updateTriggerText();
    }

    function updateItems(newItems) {
      const nextItems = normalizeItems(newItems);
      const unchanged = nextItems.length === currentItems.length && nextItems.every((v, idx) => v === currentItems[idx]);
      if (unchanged) return;

      if (pendingInitial !== null && nextItems.length > 0) {
        const valid = pendingInitial.filter(v => nextItems.includes(v));
        selectedState = (valid.length > 0 && valid.length < nextItems.length) ? valid : null;
        pendingInitial = null;
      } else if (selectedState !== null) {
        const valid = selectedState.filter(v => nextItems.includes(v));
        selectedState = (valid.length > 0 && valid.length < nextItems.length) ? valid : null;
      }

      currentItems = nextItems;
      rebuild();
    }

    rebuild();

    return {
      getSelectedValues,
      getActiveSelection,
      updateItems
    };
  }

  /**
   * Set Up Custom Checkbox Dropdown for Model Selections
   */
  function setupCustomDropdown(availableModels, onSelectionChange, initialSelected = null) {
    const inst = setupMultiSelectDropdown({
      wrapperId: 'modelSelectWrapper',
      triggerId: 'modelSelectTrigger',
      dropdownId: 'modelDropdown',
      allLabel: 'All Models',
      selectAllBtnId: 'selectAllModelsBtn',
      selectAllChkId: 'chk_all_models',
      optionClass: 'model-option',
      dataAttr: 'data-model',
      idPrefix: 'chk_model',
      singular: 'Model',
      plural: 'Models',
      showSingleItemName: false,
      renderLabel: (m) => `<span class="tag ${getModelClass(m)}">${escapeHtml(m)}</span>`,
      items: availableModels,
      onSelectionChange,
      initialSelected
    });
    if (!inst) return;
    return {
      getSelectedModels: inst.getSelectedValues,
      updateModels: inst.updateItems
    };
  }

  /**
   * Set Up Custom Checkbox Dropdown for Route Selections
   */
  function setupRouteDropdown(availableRoutes, onSelectionChange, initialSelected = null) {
    const inst = setupMultiSelectDropdown({
      wrapperId: 'routeSelectWrapper',
      triggerId: 'routeSelectTrigger',
      dropdownId: 'routeDropdown',
      allLabel: 'All Routes',
      selectAllBtnId: 'selectAllRoutesBtn',
      selectAllChkId: 'chk_all_routes',
      optionClass: 'route-option',
      dataAttr: 'data-route',
      idPrefix: 'chk_route',
      singular: 'Route',
      plural: 'Routes',
      showSingleItemName: true,
      emptyText: 'No routes detected yet',
      sortItems: (arr) => [...arr].sort((a, b) => a.localeCompare(b)),
      renderLabel: (r) => `<span class="tag tag-provider tag-provider-success">${escapeHtml(r)}</span>`,
      items: availableRoutes,
      onSelectionChange,
      initialSelected
    });
    if (!inst) return null;
    return {
      getSelectedRoutes: inst.getSelectedValues,
      getActiveFilterRoutes: inst.getActiveSelection,
      updateRoutes: inst.updateItems
    };
  }
  /**
   * Render Performance Analyzer Tab
   * Aggregates stats by hour-of-day and dynamically compares top 2 most active models
   */
  function renderPerformanceAnalyzer(calls) {
    const duelEl = document.getElementById('modelDuelContainer');
    if (!duelEl) return null;

    const duelTitle = document.getElementById('modelDuelTitle');

    if (!calls || !calls.length) {
      if (duelTitle) duelTitle.textContent = 'Model Performance Duel';
      duelEl.innerHTML = '<div class="loading-overlay">No telemetry data available for analysis. Adjust your date filters.</div>';
      const effTbody = document.getElementById('tokenEfficiencyTableBody');
      if (effTbody) {
        effTbody.innerHTML = '<tr><td colspan="6" class="loading" style="text-align:center;">No telemetry data matching current filters.</td></tr>';
      }
      const optReport = document.getElementById('tokenOptimizationReport');
      if (optReport) optReport.innerHTML = '';
      const insightsEl = document.getElementById('performanceInsightsContainer');
      if (insightsEl) insightsEl.innerHTML = '';
      return null;
    }

    // 1. Determine top 2 most-used models dynamically by input tokens
    const modelInputTokens = {};
    calls.forEach(c => {
      if (!c.model || c.model === 'unknown' || c.model === 'System / Non-Inference') return;
      const inp = c.input_tokens || 0;
      modelInputTokens[c.model] = (modelInputTokens[c.model] || 0) + inp;
    });

    const sortedModels = Object.keys(modelInputTokens).filter(m => (modelInputTokens[m] || 0) > 0).sort((a, b) => modelInputTokens[b] - modelInputTokens[a]);

    if (sortedModels.length < 2) {
      const singleModel = sortedModels[0] || 'Unknown';
      const escSingle = escapeHtml(singleModel);
      if (duelTitle) duelTitle.textContent = `Model Performance: ${singleModel}`;
      duelEl.innerHTML = `<div class="loading-overlay" style="padding: 24px; text-align: center; color: var(--text-muted);">A performance duel requires at least 2 distinct active models. Currently only <b>${escSingle}</b> is active in this time filter. Select additional models in the filter to compare head-to-head.</div>`;
    } else {
      const modelA = sortedModels[0];
      const modelB = sortedModels[1];

      if (duelTitle) duelTitle.textContent = `Model Performance Duel: ${modelA} vs ${modelB}`;

      const duelData = {
        modelA: { name: modelA, calls: 0, inputTok: 0, outputTok: 0, ttfbSum: 0, ttfbCount: 0, rttSum: 0, rttCount: 0, tpsOutput: 0, tpsTotalMs: 0, errors: 0 },
        modelB: { name: modelB, calls: 0, inputTok: 0, outputTok: 0, ttfbSum: 0, ttfbCount: 0, rttSum: 0, rttCount: 0, tpsOutput: 0, tpsTotalMs: 0, errors: 0 }
      };

      calls.forEach(c => {
        if (!c.model) return;
        let grp = null;
        if (c.model === modelA) grp = duelData.modelA;
        else if (c.model === modelB) grp = duelData.modelB;

        if (grp) {
          const cnt = c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1;
          grp.calls += cnt;
          grp.inputTok += (c.input_tokens || 0);
          grp.outputTok += (c.output_tokens || 0);
          if (c.ttfb_ms !== null && c.ttfb_ms !== undefined) {
            grp.ttfbSum += c.ttfb_ms * cnt;
            grp.ttfbCount += cnt;
          }
          if (c.total_ms !== null && c.total_ms !== undefined) {
            grp.rttSum += c.total_ms * cnt;
            grp.rttCount += cnt;
          }
          if ((c.output_tokens || 0) > 0 && (c.total_ms || 0) > 0) {
            grp.tpsOutput += (c.output_tokens || 0);
            grp.tpsTotalMs += (c.total_ms || 0) * cnt;
          }
          if (c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300))) grp.errors += cnt;
        }
      });

      const calcPct = (part, total) => total ? (part / total * 100) : 100;

      const summaryA = {
        calls: duelData.modelA.calls,
        avgTtfb: duelData.modelA.ttfbCount > 0 ? (duelData.modelA.ttfbSum / duelData.modelA.ttfbCount) : 0,
        avgRtt: duelData.modelA.rttCount > 0 ? (duelData.modelA.rttSum / duelData.modelA.rttCount) : 0,
        avgTps: duelData.modelA.tpsTotalMs > 0 ? (duelData.modelA.tpsOutput / (duelData.modelA.tpsTotalMs / 1000)) : 0,
        successRate: 100 - calcPct(duelData.modelA.errors, duelData.modelA.calls),
        totalTokens: duelData.modelA.inputTok + duelData.modelA.outputTok
      };

      const summaryB = {
        calls: duelData.modelB.calls,
        avgTtfb: duelData.modelB.ttfbCount > 0 ? (duelData.modelB.ttfbSum / duelData.modelB.ttfbCount) : 0,
        avgRtt: duelData.modelB.rttCount > 0 ? (duelData.modelB.rttSum / duelData.modelB.rttCount) : 0,
        avgTps: duelData.modelB.tpsTotalMs > 0 ? (duelData.modelB.tpsOutput / (duelData.modelB.tpsTotalMs / 1000)) : 0,
        successRate: 100 - calcPct(duelData.modelB.errors, duelData.modelB.calls),
        totalTokens: duelData.modelB.inputTok + duelData.modelB.outputTok
      };

      const winner = {};
      if (summaryA.calls && summaryB.calls) {
        if (summaryA.avgTtfb > 0 && summaryB.avgTtfb > 0) {
          winner.ttfb = summaryA.avgTtfb < summaryB.avgTtfb ? 'modelA' : (summaryA.avgTtfb > summaryB.avgTtfb ? 'modelB' : 'draw');
        } else if (summaryA.avgTtfb > 0) {
          winner.ttfb = 'modelA';
        } else if (summaryB.avgTtfb > 0) {
          winner.ttfb = 'modelB';
        } else {
          winner.ttfb = 'draw';
        }

        if (summaryA.avgRtt > 0 && summaryB.avgRtt > 0) {
          winner.rtt = summaryA.avgRtt < summaryB.avgRtt ? 'modelA' : (summaryA.avgRtt > summaryB.avgRtt ? 'modelB' : 'draw');
        } else if (summaryA.avgRtt > 0) {
          winner.rtt = 'modelA';
        } else if (summaryB.avgRtt > 0) {
          winner.rtt = 'modelB';
        } else {
          winner.rtt = 'draw';
        }

        if (summaryA.avgTps > 0 || summaryB.avgTps > 0) {
          winner.tps = summaryA.avgTps > summaryB.avgTps ? 'modelA' : (summaryA.avgTps < summaryB.avgTps ? 'modelB' : 'draw');
        } else {
          winner.tps = 'draw';
        }

        winner.success = summaryA.successRate > summaryB.successRate ? 'modelA' : (summaryA.successRate === summaryB.successRate ? 'draw' : 'modelB');
      }

      const colorA = TelemetryCharts.getModelColor(modelA);
      const colorB = TelemetryCharts.getModelColor(modelB);

      let html = `
        <div class="duel-layout">
          <div>
            <table style="width: 100%; font-size: 13px;">
              <thead>
                <tr>
                  <th>Performance Metric</th>
                  <th style="color:${colorA};">${modelA}</th>
                  <th style="color:${colorB};">${modelB}</th>
                  <th>Winner</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td><b>Total Requests</b></td>
                  <td class="num">${formatNum(summaryA.calls)}</td>
                  <td class="num">${formatNum(summaryB.calls)}</td>
                  <td>${summaryA.calls > summaryB.calls ? `🔥 ${modelA} (More data)` : summaryB.calls > summaryA.calls ? `🔥 ${modelB} (More data)` : 'Draw'}</td>
                </tr>
                <tr>
                  <td><b>Avg Time to First Token (TTFT)</b></td>
                  <td class="num" style="${winner.ttfb === 'modelA' ? 'color:var(--green); font-weight:600;' : ''}">${formatMs(summaryA.avgTtfb)}</td>
                  <td class="num" style="${winner.ttfb === 'modelB' ? 'color:var(--green); font-weight:600;' : ''}">${formatMs(summaryB.avgTtfb)}</td>
                  <td>${winner.ttfb === 'modelA' ? `🏆 ${modelA}` : winner.ttfb === 'modelB' ? `🏆 ${modelB}` : '—'}</td>
                </tr>
                <tr>
                  <td><b>Avg Latency (RTT)</b></td>
                  <td class="num" style="${winner.rtt === 'modelA' ? 'color:var(--green); font-weight:600;' : ''}">${formatMs(summaryA.avgRtt)}</td>
                  <td class="num" style="${winner.rtt === 'modelB' ? 'color:var(--green); font-weight:600;' : ''}">${formatMs(summaryB.avgRtt)}</td>
                  <td>${winner.rtt === 'modelA' ? `🏆 ${modelA}` : winner.rtt === 'modelB' ? `🏆 ${modelB}` : '—'}</td>
                </tr>
                <tr>
                  <td><b>Avg Generation Speed (tok/s)</b></td>
                  <td class="num" style="${winner.tps === 'modelA' ? 'color:var(--green); font-weight:600;' : ''}">${formatTps(summaryA.avgTps)}</td>
                  <td class="num" style="${winner.tps === 'modelB' ? 'color:var(--green); font-weight:600;' : ''}">${formatTps(summaryB.avgTps)}</td>
                  <td>${winner.tps === 'modelA' ? `🏆 ${modelA}` : winner.tps === 'modelB' ? `🏆 ${modelB}` : '—'}</td>
                </tr>
                <tr>
                  <td><b>Success Rate (Reliability)</b></td>
                  <td class="num" style="${winner.success === 'modelA' ? 'color:var(--green); font-weight:600;' : ''}">${summaryA.successRate.toFixed(1)}%</td>
                  <td class="num" style="${winner.success === 'modelB' ? 'color:var(--green); font-weight:600;' : ''}">${summaryB.successRate.toFixed(1)}%</td>
                  <td>${winner.success === 'modelA' ? `🏆 ${modelA}` : winner.success === 'modelB' ? `🏆 ${modelB}` : winner.success === 'draw' ? '🤝 Draw' : '—'}</td>
                </tr>
              </tbody>
            </table>
          </div>
      `;

      const speedWinner = winner.ttfb === 'modelA' ? modelA : (winner.ttfb === 'modelB' ? modelB : null);
      let speedText = 'Both models show comparable startup latency.';
      if (speedWinner) {
        if (summaryA.avgTtfb > 0 && summaryB.avgTtfb > 0) {
          const higherTtfb = Math.max(summaryA.avgTtfb, summaryB.avgTtfb);
          const lowerTtfb = Math.min(summaryA.avgTtfb, summaryB.avgTtfb);
          const speedPct = ((higherTtfb - lowerTtfb) / higherTtfb * 100).toFixed(0);
          speedText = `<b>${speedWinner}</b> starts generating text faster, leading by <b>${speedPct}%</b> in average Time to First Token. Use ${speedWinner} for interactive UI prompts or real-time autocomplete tasks where immediate response is critical.`;
        } else {
          speedText = `<b>${speedWinner}</b> has streaming TTFT recorded (avg <b>${formatMs(summaryA.avgTtfb || summaryB.avgTtfb)}</b>). Use ${speedWinner} for interactive UI prompts or real-time tasks.`;
        }
      }

      const genWinner = winner.tps === 'modelA' ? modelA : (winner.tps === 'modelB' ? modelB : null);
      let genText = 'Both models show comparable token generation speeds.';
      if (genWinner) {
        if (Math.min(summaryA.avgTps, summaryB.avgTps) > 0) {
          const higherTps = Math.max(summaryA.avgTps, summaryB.avgTps);
          const lowerTps = Math.min(summaryA.avgTps, summaryB.avgTps);
          const genPct = ((higherTps - lowerTps) / lowerTps * 100).toFixed(0);
          genText = `<b>${genWinner}</b> prints tokens at a higher velocity, winning by <b>${genPct}%</b> in raw generation throughput (${formatTps(higherTps)} vs ${formatTps(lowerTps)} tok/s). Use ${genWinner} for bulk agent summaries, code generation, or long reasoning tasks.`;
        } else {
          const maxTps = Math.max(summaryA.avgTps, summaryB.avgTps);
          genText = `<b>${genWinner}</b> is generating streaming tokens at <b>${formatTps(maxTps)} tok/s</b>. Use ${genWinner} for bulk agent summaries or code generation tasks.`;
        }
      }

      const recommendation = `
        <div style="background: rgba(255,255,255,0.02); border: 1px solid var(--border); border-radius: 8px; padding: 16px; display:flex; flex-direction:column; gap:12px;">
          <h4 style="font-size:13px; text-transform:uppercase; color:var(--accent); margin-bottom:4px;">💡 Telemetry Recommendation Report</h4>
          <p style="font-size:13px; line-height: 1.6;">
            • <b>Latency & Startup (TTFT)</b>: ${speedText}
          </p>
          <p style="font-size:13px; line-height: 1.6;">
            • <b>Generation Speed</b>: ${genText}
          </p>
          <p style="font-size:13px; line-height: 1.5; color:var(--text-muted); font-size:12px; margin-top:8px;">
            * Analysis is computed dynamically comparing the top 2 models by input token volume over the selected time range (${formatNum(summaryA.calls)} ${modelA} calls vs ${formatNum(summaryB.calls)} ${modelB} calls).
          </p>
        </div>
      `;

      html += recommendation + '</div>';
      duelEl.innerHTML = html;
    }

    // Compute Token Efficiency by Model
    const modelTokenStats = {};
    calls.forEach(c => {
      if (!c.model || c.model === 'unknown') return;
      const m = c.model;
      const cnt = c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1;
      
      if (!modelTokenStats[m]) {
        modelTokenStats[m] = { name: m, calls: 0, input: 0, output: 0, total: 0 };
      }
      const s = modelTokenStats[m];
      s.calls += cnt;
      s.input += (c.input_tokens || 0);
      s.output += (c.output_tokens || 0);
      s.total += (c.input_tokens || 0) + (c.output_tokens || 0);
    });

    const efficiencyRows = Object.values(modelTokenStats)
      .filter(s => s.calls > 0 && s.total > 0)
      .map(s => {
      const avgInput = s.calls > 0 ? (s.input / s.calls) : 0;
      const avgOutput = s.calls > 0 ? (s.output / s.calls) : 0;
      const ratio = avgOutput > 0 ? (avgInput / avgOutput) : 0;
      return {
        ...s,
        avgInput,
        avgOutput,
        ratio
      };
    });

    const tableBody = document.getElementById('tokenEfficiencyTableBody');
    if (tableBody) {
      if (efficiencyRows.length === 0) {
        tableBody.innerHTML = '<tr><td colspan="8" style="text-align:center; color:var(--text-dim); padding:12px;">No token data available.</td></tr>';
      } else {
        tableBody.innerHTML = efficiencyRows.map(r => `
          <tr style="border-bottom:1px solid rgba(255,255,255,0.02);">
            <td style="padding:8px 12px; font-weight:600;"><span class="tag ${getModelClass(r.name)}">${r.name}</span></td>
            <td class="num">${formatNum(r.calls)}</td>
            <td class="num">${formatNum(r.input)}</td>
            <td class="num">${formatNum(r.output)}</td>
            <td class="num" style="color:var(--accent); font-weight:600;">${formatNum(r.total)}</td>
            <td class="num">${formatNum(Math.round(r.avgInput))}</td>
            <td class="num">${formatNum(Math.round(r.avgOutput))}</td>
            <td class="num">${r.ratio ? `${r.ratio.toFixed(2)}x` : '—'}</td>
          </tr>
        `).join('');
      }
    }

    const reportEl = document.getElementById('tokenOptimizationReport');
    if (reportEl) {
      if (efficiencyRows.length === 0) {
        reportEl.innerHTML = '<p style="color:var(--text-muted)">Awaiting telemetry data to calculate recommendations...</p>';
      } else {
        // Find top token consumer
        const topConsumer = [...efficiencyRows].sort((a,b) => b.total - a.total)[0];
        const totalTokensAcrossAll = efficiencyRows.reduce((sum, r) => sum + r.total, 0);
        const consumerShare = totalTokensAcrossAll > 0 ? (topConsumer.total / totalTokensAcrossAll * 100).toFixed(0) : 0;
        
        // Find highest prompt ratio
        const highestRatioModel = [...efficiencyRows].filter(r => r.ratio > 0).sort((a,b) => b.ratio - a.ratio)[0];
        
        // Find highest avg tokens per call
        const highestAvgTokensModel = [...efficiencyRows].sort((a,b) => (b.avgInput + b.avgOutput) - (a.avgInput + a.avgOutput))[0];
        
        let reportHtml = `
          <h4 style="font-size:13px; text-transform:uppercase; color:var(--green); margin-bottom:4px;">💡 Token Optimization Recommendations</h4>
        `;
        
        if (topConsumer) {
          reportHtml += `
            <p style="font-size:13px; line-height:1.6;">
              • <b>Major Consumer</b>: Model <b>${topConsumer.name}</b> is responsible for <b>${consumerShare}%</b> of all tokens used (<b>${formatNum(topConsumer.total)}</b> tokens). 
              Focus optimization efforts here first to achieve maximum token reduction.
            </p>
          `;
        }
        
        if (highestRatioModel && highestRatioModel.ratio > 1.5) {
          reportHtml += `
            <p style="font-size:13px; line-height:1.6;">
              • <b>Prompt Bloat Alert</b>: <b>${highestRatioModel.name}</b> has a high Prompt-to-Completion ratio of <b>${highestRatioModel.ratio.toFixed(2)}x</b> 
              (avg prompt size <b>${formatNum(Math.round(highestRatioModel.avgInput))}</b> tokens vs completion size <b>${formatNum(Math.round(highestRatioModel.avgOutput))}</b> tokens). 
              Consider implementing <b>context caching</b>, shortening system prompts, or compressing few-shot examples.
            </p>
          `;
        } else {
          reportHtml += `
            <p style="font-size:13px; line-height:1.6;">
              • <b>Input/Output Balance</b>: Prompt-to-completion ratios are healthy. Output tokens dominate or are balanced with input tokens, indicating efficient prompt designs.
            </p>
          `;
        }
        
        if (highestAvgTokensModel && (highestAvgTokensModel.avgInput + highestAvgTokensModel.avgOutput) > 2000) {
          const avgTotal = Math.round(highestAvgTokensModel.avgInput + highestAvgTokensModel.avgOutput);
          reportHtml += `
            <p style="font-size:13px; line-height:1.6;">
              • <b>Heavy Request Overhead</b>: <b>${highestAvgTokensModel.name}</b> has a high average token density of <b>${formatNum(avgTotal)}</b> tokens per call. 
              Review application flows using this model to verify if large text blocks are being re-sent redundantly.
            </p>
          `;
        }
        
        reportHtml += `
          <p style="font-size:11px; line-height:1.5; color:var(--text-muted); margin-top:8px; border-top: 1px solid rgba(255,255,255,0.05); padding-top:8px;">
            <b>Suggested Strategy</b>: To minimize total token usage over time:
            <br>1. Shorten high-frequency prompts for ${topConsumer ? topConsumer.name : 'top models'}.
            <br>2. Set max_tokens limits on completions to avoid runaway generation outputs.
            <br>3. Avoid sending complete chat histories if older messages are not relevant to context.
          </p>
        `;
        
        reportEl.innerHTML = reportHtml;
      }
    }

    // Aggregate Hour of Day stats (local time) using only raw uncompacted calls
    // Rolled-up 30-day buckets carry synthetic 00:00:00Z timestamps and must not distort sub-daily patterns.
    const rawCallsForSubDaily = calls.filter(c => {
      const cnt = c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1;
      return cnt <= 1;
    });

    const hourData = Array.from({ length: 24 }, (_, i) => ({
      hour: i,
      calls: 0,
      errors: 0,
      rttSum: 0,
      rttCount: 0,
      ttfbSum: 0,
      ttfbCount: 0
    }));

    rawCallsForSubDaily.forEach(c => {
      const d = new Date(c.timestamp);
      const h = d.getHours(); // Local hour of day!
      const cnt = 1;
      
      hourData[h].calls += cnt;
      if (c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300))) {
        hourData[h].errors += cnt;
      }
      if (c.total_ms) {
        hourData[h].rttSum += (c.total_ms / 1000) * cnt; // in seconds
        hourData[h].rttCount += cnt;
      }
      if (c.ttfb_ms) {
        hourData[h].ttfbSum += c.ttfb_ms * cnt; // in milliseconds
        hourData[h].ttfbCount += cnt;
      }
    });

    // ──────── Actionable Insights & Matrix Heatmaps ────────
    const insightsEl = document.getElementById('performanceInsightsContainer');
    if (insightsEl) {
      const activeModelsSet = new Set();
      rawCallsForSubDaily.forEach(c => {
        if (c.model) activeModelsSet.add(c.model);
      });
      const activeModels = Array.from(activeModelsSet).sort();

      const modelStats = {};
      activeModels.forEach(m => {
        modelStats[m] = {
          name: m,
          periods: {
            Night: { calls: 0, rttSum: 0, rttCount: 0, errors: 0, tpsSum: 0, tpsCount: 0 },
            Morning: { calls: 0, rttSum: 0, rttCount: 0, errors: 0, tpsSum: 0, tpsCount: 0 },
            Afternoon: { calls: 0, rttSum: 0, rttCount: 0, errors: 0, tpsSum: 0, tpsCount: 0 },
            Evening: { calls: 0, rttSum: 0, rttCount: 0, errors: 0, tpsSum: 0, tpsCount: 0 }
          },
          days: Array.from({ length: 7 }, () => ({
            calls: 0, rttSum: 0, rttCount: 0, errors: 0, tpsSum: 0, tpsCount: 0
          }))
        };
      });

      const getPeriod = (hour) => {
        if (hour >= 0 && hour < 6) return 'Night';
        if (hour >= 6 && hour < 12) return 'Morning';
        if (hour >= 12 && hour < 18) return 'Afternoon';
        return 'Evening';
      };

      rawCallsForSubDaily.forEach(c => {
        if (!c.model) return;
        const m = c.model;
        const stats = modelStats[m];
        if (!stats) return;

        const d = new Date(c.timestamp);
        const hour = d.getHours();
        const day = d.getDay(); // 0 = Sunday, 1 = Monday, etc.
        const cnt = 1;
        const period = getPeriod(hour);

        // Period stats
        stats.periods[period].calls += cnt;
        if (c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300))) stats.periods[period].errors += cnt;
        if (c.total_ms) {
          stats.periods[period].rttSum += c.total_ms * cnt;
          stats.periods[period].rttCount += cnt;
        }
        if (c.tokens_per_s) {
          stats.periods[period].tpsSum += c.tokens_per_s * cnt;
          stats.periods[period].tpsCount += cnt;
        }

        // Day stats
        stats.days[day].calls += cnt;
        if (c.error || (c.status_code && (c.status_code < 200 || c.status_code >= 300))) stats.days[day].errors += cnt;
        if (c.total_ms) {
          stats.days[day].rttSum += c.total_ms * cnt;
          stats.days[day].rttCount += cnt;
        }
        if (c.tokens_per_s) {
          stats.days[day].tpsSum += c.tokens_per_s * cnt;
          stats.days[day].tpsCount += cnt;
        }
      });

      if (activeModels.length === 0) {
        if (calls.length > 0 && rawCallsForSubDaily.length === 0) {
          insightsEl.innerHTML = '<div style="color:var(--text-muted); padding:20px; text-align:center;">Time-of-day and day-of-week matrices require raw uncompacted calls (recent 30-day window). Model Duel and Token Efficiency above reflect the full historical 30-day rollup data.</div>';
        } else {
          insightsEl.innerHTML = '<div style="color:var(--text-muted); padding:20px; text-align:center;">No telemetry data available for performance insights. Adjust your date filters.</div>';
        }
      } else {
        const bestPeriodPerModel = {};
        const bestDayPerModel = {};

        Object.keys(modelStats).forEach(m => {
          const stats = modelStats[m];
          
          let minRtt = Infinity;
          let bestP = null;
          Object.keys(stats.periods).forEach(p => {
            const periodStats = stats.periods[p];
            if (periodStats.rttCount > 0) {
              const avgRtt = periodStats.rttSum / periodStats.rttCount;
              if (avgRtt < minRtt) {
                minRtt = avgRtt;
                bestP = p;
              }
            }
          });
          bestPeriodPerModel[m] = { period: bestP, rtt: minRtt };

          let minDayRtt = Infinity;
          let bestD = null;
          for (let d = 0; d < 7; d++) {
            const dayStats = stats.days[d];
            if (dayStats.rttCount > 0) {
              const avgRtt = dayStats.rttSum / dayStats.rttCount;
              if (avgRtt < minDayRtt) {
                minDayRtt = avgRtt;
                bestD = d;
              }
            }
          }
          bestDayPerModel[m] = { day: bestD, rtt: minDayRtt };
        });

        // Overall period stats
        const overallPeriods = {
          Night: { rttSum: 0, rttCount: 0 },
          Morning: { rttSum: 0, rttCount: 0 },
          Afternoon: { rttSum: 0, rttCount: 0 },
          Evening: { rttSum: 0, rttCount: 0 }
        };
        const overallDays = Array.from({ length: 7 }, () => ({ rttSum: 0, rttCount: 0 }));

        rawCallsForSubDaily.forEach(c => {
          if (!c.total_ms) return;
          const cnt = 1;
          const d = new Date(c.timestamp);
          const hour = d.getHours();
          const day = d.getDay();

          const period = getPeriod(hour);
          overallPeriods[period].rttSum += c.total_ms * cnt;
          overallPeriods[period].rttCount += cnt;

          overallDays[day].rttSum += c.total_ms * cnt;
          overallDays[day].rttCount += cnt;
        });

        let bestOverallPeriod = null, worstOverallPeriod = null;
        let minOverallRtt = Infinity, maxOverallRtt = -Infinity;
        Object.keys(overallPeriods).forEach(p => {
          const stats = overallPeriods[p];
          if (stats.rttCount > 0) {
            const avg = stats.rttSum / stats.rttCount;
            if (avg < minOverallRtt) {
              minOverallRtt = avg;
              bestOverallPeriod = p;
            }
            if (avg > maxOverallRtt) {
              maxOverallRtt = avg;
              worstOverallPeriod = p;
            }
          }
        });

        let weekdayRttSum = 0, weekdayCount = 0;
        let weekendRttSum = 0, weekendCount = 0;
        for (let d = 0; d < 7; d++) {
          const stats = overallDays[d];
          if (stats.rttCount > 0) {
            if (d === 0 || d === 6) {
              weekendRttSum += stats.rttSum;
              weekendCount += stats.rttCount;
            } else {
              weekdayRttSum += stats.rttSum;
              weekdayCount += stats.rttCount;
            }
          }
        }
        const avgWeekday = weekdayCount ? (weekdayRttSum / weekdayCount) : 0;
        const avgWeekend = weekendCount ? (weekendRttSum / weekendCount) : 0;

        let bestOverallDay = null, worstOverallDay = null;
        let minOverallDayRtt = Infinity, maxOverallDayRtt = -Infinity;
        for (let d = 0; d < 7; d++) {
          const stats = overallDays[d];
          if (stats.rttCount > 0) {
            const avg = stats.rttSum / stats.rttCount;
            if (avg < minOverallDayRtt) {
              minOverallDayRtt = avg;
              bestOverallDay = d;
            }
            if (avg > maxOverallDayRtt) {
              maxOverallDayRtt = avg;
              worstOverallDay = d;
            }
          }
        }

        let recommendationsHtml = '';

        if (bestOverallPeriod && worstOverallPeriod && minOverallRtt !== Infinity && maxOverallRtt !== -Infinity) {
          const slowdown = minOverallRtt > 0 ? Math.round(((maxOverallRtt - minOverallRtt) / minOverallRtt) * 100) : 0;
          recommendationsHtml += `
            <p style="font-size:13px; line-height:1.6; margin-bottom:8px;">
              • <b>Optimal Time of Day</b>: Across all models, response times are fastest during the <b>${bestOverallPeriod}</b> period (average latency <b>${formatMs(minOverallRtt)}</b>) and slowest during the <b>${worstOverallPeriod}</b> period (average latency <b>${formatMs(maxOverallRtt)}</b>), representing a <b>${slowdown}%</b> average latency penalty during peak periods.
            </p>
          `;
        }

        if (avgWeekday && avgWeekend) {
          const diffPct = avgWeekday > 0 ? Math.round(((avgWeekday - avgWeekend) / avgWeekday) * 100) : 0;
          const directionWord = avgWeekend < avgWeekday ? 'faster' : 'slower';
          const absDiffPct = Math.abs(diffPct);
          recommendationsHtml += `
            <p style="font-size:13px; line-height:1.6; margin-bottom:8px;">
              • <b>Weekday vs. Weekend Load</b>: Weekend API latency averages <b>${formatMs(avgWeekend)}</b> compared to <b>${formatMs(avgWeekday)}</b> on weekdays. Weekend calls are <b>${absDiffPct}% ${directionWord}</b>, likely due to lower upstream corporate/academia usage of the e-INFRA servers.
            </p>
          `;
        }

        if (bestOverallDay !== null && worstOverallDay !== null && minOverallDayRtt !== Infinity && maxOverallDayRtt !== -Infinity) {
          const dayNamesList = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
          const bestDayName = dayNamesList[bestOverallDay];
          const worstDayName = dayNamesList[worstOverallDay];
          const dayDiffPct = minOverallDayRtt > 0 ? Math.round(((maxOverallDayRtt - minOverallDayRtt) / minOverallDayRtt) * 100) : 0;
          recommendationsHtml += `
            <p style="font-size:13px; line-height:1.6; margin-bottom:8px;">
              • <b>Optimal Day of the Week</b>: Overall telemetry shows <b>${bestDayName}</b> is the best performing day of the week (average latency <b>${formatMs(minOverallDayRtt)}</b>), while <b>${worstDayName}</b> experiences the highest congestion (average latency <b>${formatMs(maxOverallDayRtt)}</b>, a <b>${dayDiffPct}%</b> slowdown compared to the optimal day).
            </p>
          `;
        }

        let modelDispatchText = '';
        Object.keys(bestPeriodPerModel).forEach(m => {
          const b = bestPeriodPerModel[m];
          if (b.period) {
            modelDispatchText += `<b>${m}</b> performs best during the <b>${b.period}</b> (avg ${formatMs(b.rtt)}), `;
          }
        });
        if (modelDispatchText) {
          modelDispatchText = modelDispatchText.replace(/,\s*$/, '');
          recommendationsHtml += `
            <p style="font-size:13px; line-height:1.6; margin-bottom:8px;">
              • <b>Model Performance Hotspots</b>: ${modelDispatchText}. Consider scheduling bulk offline tasks (like embeddings or document synthesis) during these optimal hours.
            </p>
          `;
        }

        let errorHotspots = [];
        Object.keys(modelStats).forEach(m => {
          const stats = modelStats[m];
          Object.keys(stats.periods).forEach(p => {
            const periodStats = stats.periods[p];
            if (periodStats.calls > 10) {
              const errRate = (periodStats.errors / periodStats.calls) * 100;
              if (errRate > 5.0) {
                errorHotspots.push(`<b>${m}</b> during <b>${p}</b> (${errRate.toFixed(1)}% error rate)`);
              }
            }
          });
        });

        if (errorHotspots.length > 0) {
          recommendationsHtml += `
            <p style="font-size:13px; line-height:1.6; margin-bottom:8px; color: var(--orange);">
              • <b>⚠️ High-Error Risk Windows</b>: Telemetry shows elevated failure/timeout rates for: ${errorHotspots.join(', ')}. Use alternative models during these specific windows to maintain service availability.
            </p>
          `;
        } else {
          recommendationsHtml += `
            <p style="font-size:13px; line-height:1.6; margin-bottom:8px; color: var(--green);">
              • <b>Stability Check</b>: No significant hour-of-day or day-of-week rate limit error hotspots detected (>5% failure rate). Service reliability remains uniform across the operational hours.
            </p>
          `;
        }

        const renderCell = (cellStats, isBest) => {
          if (!cellStats || cellStats.calls === 0) return `<td class="num" style="color:var(--text-dim); text-align:right;">—</td>`;
          const avgRtt = cellStats.rttCount ? (cellStats.rttSum / cellStats.rttCount) : 0;
          const successRate = 100 - (cellStats.calls ? (cellStats.errors / cellStats.calls * 100) : 0);
          const avgTps = cellStats.tpsCount ? (cellStats.tpsSum / cellStats.tpsCount) : 0;
          
          let style = 'padding: 8px 12px; border-bottom: 1px solid rgba(255,255,255,0.02); text-align:right;';
          let badge = '';
          if (isBest) {
            style = 'background: rgba(63, 185, 80, 0.08); border: 1px solid rgba(63, 185, 80, 0.2); font-weight:600; padding: 8px 12px; text-align:right;';
            badge = ' 🌟';
          }
          
          const rttText = avgRtt ? formatMs(avgRtt) : '—';
          const tpsText = avgTps ? `${avgTps.toFixed(0)} t/s` : '';
          
          return `
            <td class="num" style="${style}" title="Calls: ${cellStats.calls}\nErrors: ${cellStats.errors}\nSuccess: ${successRate.toFixed(1)}%">
              <div style="font-size:12px;">${rttText}${badge}</div>
              <div style="font-size:10px; color:var(--text-muted);">${successRate.toFixed(0)}% succ${tpsText ? ` • ${tpsText}` : ''}</div>
            </td>
          `;
        };

        const periodsList = ['Night', 'Morning', 'Afternoon', 'Evening'];
        let tablesHtml = `
          <div style="background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 16px; margin-bottom: 16px;">
            <h4 style="font-size:13px; text-transform:uppercase; color:var(--accent); margin-bottom:12px;">📊 Model Performance Matrix: Hour of Day</h4>
            <div class="table-responsive">
              <table style="width:100%; border-collapse: collapse; font-size:12px;">
                <thead>
                  <tr style="border-bottom:1px solid var(--border);">
                    <th style="text-align:left; padding:8px 12px;">Model</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Night (00-06)</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Morning (06-12)</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Afternoon (12-18)</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Evening (18-24)</th>
                  </tr>
                </thead>
                <tbody>
                  ${Object.keys(modelStats).map(m => {
                    const stats = modelStats[m];
                    const bestP = bestPeriodPerModel[m].period;
                    return `
                      <tr style="border-bottom:1px solid rgba(255,255,255,0.02);">
                        <td style="padding:8px 12px; text-align:left; font-weight:600;"><span class="tag ${getModelClass(m)}">${m}</span></td>
                        ${periodsList.map(p => renderCell(stats.periods[p], p === bestP)).join('')}
                      </tr>
                    `;
                  }).join('')}
                </tbody>
              </table>
            </div>
          </div>

          <div style="background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 16px; margin-bottom: 16px;">
            <h4 style="font-size:13px; text-transform:uppercase; color:var(--purple); margin-bottom:12px;">📅 Model Performance Matrix: Day of Week</h4>
            <div class="table-responsive">
              <table style="width:100%; border-collapse: collapse; font-size:12px;">
                <thead>
                  <tr style="border-bottom:1px solid var(--border);">
                    <th style="text-align:left; padding:8px 12px;">Model</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Mon</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Tue</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Wed</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Thu</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Fri</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Sat</th>
                    <th class="num" style="padding:8px 12px; text-align:right;">Sun</th>
                  </tr>
                </thead>
                <tbody>
                  ${Object.keys(modelStats).map(m => {
                    const stats = modelStats[m];
                    const bestD = bestDayPerModel[m].day;
                    const daysOrder = [1, 2, 3, 4, 5, 6, 0];
                    return `
                      <tr style="border-bottom:1px solid rgba(255,255,255,0.02);">
                        <td style="padding:8px 12px; text-align:left; font-weight:600;"><span class="tag ${getModelClass(m)}">${m}</span></td>
                        ${daysOrder.map(d => renderCell(stats.days[d], d === bestD)).join('')}
                      </tr>
                    `;
                  }).join('')}
                </tbody>
              </table>
            </div>
          </div>
        `;

        insightsEl.innerHTML = `
          <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 24px;">
            ${tablesHtml}
          </div>
          <div style="background: rgba(255,255,255,0.02); border: 1px solid var(--border); border-radius: 8px; padding: 16px; margin-top: 16px;">
            <h4 style="font-size:13px; text-transform:uppercase; color:var(--cyan); margin-bottom:12px;">💡 Actions & Recommendations</h4>
            ${recommendationsHtml}
          </div>
        `;
      }
    }

    return hourData;
  }

  function formatCost(val) {
    if (val === null || val === undefined) return '—';
    if (val === 0) return '$0.00';
    if (val > 0 && val < 0.00001) return '$' + val.toFixed(6);
    if (val < 0.01) return '$' + val.toFixed(5);
    if (val < 1) return '$' + val.toFixed(4);
    return '$' + val.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  function renderCostSummary(calls, modelCosts) {
    const el = document.getElementById('costSummaryBar');
    if (!el) return;

    if (!calls || !calls.length) {
      el.innerHTML = '<div class="loading-overlay">No cost data available for current selection.</div>';
      return;
    }

    let totalCost = 0;
    let inputCost = 0;
    let outputCost = 0;
    let totalCalls = 0;

    calls.forEach(c => {
      totalCost += c.total_cost || 0;
      inputCost += c.input_cost || 0;
      outputCost += c.output_cost || 0;
      totalCalls += (c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1);
    });

    const avgCostPerCall = totalCalls > 0 ? (totalCost / totalCalls) : 0;
    const costPer1kCalls = avgCostPerCall * 1000;

    const cards = [
      { label: 'Total API Cost', value: formatCost(totalCost), sub: `Across all filtered calls`, cls: totalCost > 10.0 ? 'orange' : 'green' },
      { label: 'Input Token Cost', value: formatCost(inputCost), sub: `Prompt / context spend`, cls: 'accent' },
      { label: 'Output Token Cost', value: formatCost(outputCost), sub: `Completion / generation spend`, cls: 'accent' },
      { label: 'Avg Cost / Call', value: formatCost(avgCostPerCall), sub: `Per single inference request`, cls: avgCostPerCall > 0.05 ? 'orange' : 'green' },
      { label: 'Cost / 1K Calls', value: formatCost(costPer1kCalls), sub: `Estimate for 1,000 requests`, cls: costPer1kCalls > 50.0 ? 'orange' : 'green' }
    ];

    el.innerHTML = cards.map(c => `
      <div class="stat-card ${c.cls}">
        <div class="label">${c.label}</div>
        <div class="value ${c.cls}">${c.value}</div>
        <div class="subtext">${c.sub}</div>
      </div>
    `).join('');
  }

  function renderCostTables(calls, modelCosts, currentGroupBy) {
    const tbody = document.querySelector('#costModelTable tbody');
    if (!tbody) return;

    if (!calls || !calls.length) {
      tbody.innerHTML = '<tr><td colspan="10" class="loading" style="text-align:center;">No data matching current filters.</td></tr>';
      const groupedCard = document.getElementById('groupedCostTableCard');
      if (groupedCard) groupedCard.style.display = 'none';
      const groupedContainer = document.getElementById('groupedCostTableContainer');
      if (groupedContainer) groupedContainer.innerHTML = '';
      return;
    }

    // 1. Model Breakdown
    const byModel = {};
    calls.forEach(c => {
      const m = c.model || 'System / Non-Inference';
      if (!byModel[m]) {
        byModel[m] = {
          calls: 0,
          inputTokens: 0,
          outputTokens: 0,
          inputCost: 0,
          outputCost: 0,
          totalCost: 0,
          providerSource: c.provider_source || 'Unknown',
          lastUpdated: c.last_updated || '—'
        };
      }
      const b = byModel[m];
      const callsCount = (c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1);
      b.calls += callsCount;
      b.inputTokens += c.input_tokens || 0;
      b.outputTokens += c.output_tokens || 0;
      b.inputCost += c.input_cost || 0;
      b.outputCost += c.output_cost || 0;
      b.totalCost += c.total_cost || 0;
      if (c.provider_source && c.provider_source !== 'Unknown') {
        b.providerSource = c.provider_source;
      }
      if (c.last_updated && (!b.lastUpdated || b.lastUpdated === '—' || c.last_updated > b.lastUpdated)) {
        b.lastUpdated = c.last_updated;
      }
    });

    tbody.innerHTML = Object.entries(byModel)
      .filter(([m, b]) => b.calls > 0)
      .sort((a, b) => b[1].totalCost - a[1].totalCost)
      .map(([m, b]) => {
        const avgCost = b.calls > 0 ? (b.totalCost / b.calls) : 0;
        return `
          <tr>
            <td><span class="tag ${getModelClass(m)}">${m}</span></td>
            <td class="num">${formatNum(b.calls)}</td>
            <td class="num">${formatNum(b.inputTokens)}</td>
            <td class="num">${formatNum(b.outputTokens)}</td>
            <td class="num">${formatCost(b.inputCost)}</td>
            <td class="num">${formatCost(b.outputCost)}</td>
            <td class="num" style="font-weight:600; color:var(--text-white)">${formatCost(b.totalCost)}</td>
            <td class="num">${formatCost(avgCost)}</td>
            <td><span class="tag tag-other" style="font-size: 11px;">${b.providerSource}</span></td>
            <td style="color:var(--text-dim); font-size:11px;">${b.lastUpdated}</td>
          </tr>
        `;
      }).join('');

    // 2. Grouped Cost Table (Hour/Day)
    const groupedCard = document.getElementById('groupedCostTableCard');
    const groupedContainer = document.getElementById('groupedCostTableContainer');
    
    if (currentGroupBy === 'hour' || currentGroupBy === 'day') {
      if (groupedCard) groupedCard.style.display = 'block';
      const titleText = document.getElementById('groupedCostTableTitle');
      if (titleText) {
        titleText.textContent = `Grouped Cost Summary: By ${currentGroupBy.charAt(0).toUpperCase() + currentGroupBy.slice(1)}`;
      }

      // Group calls by date key
      const byTime = {};
      calls.forEach(c => {
        const d = new Date(c.timestamp);
        let key = '';
        if (currentGroupBy === 'hour') {
          const yr = d.getFullYear();
          const mo = String(d.getMonth() + 1).padStart(2, '0');
          const dy = String(d.getDate()).padStart(2, '0');
          const hr = String(d.getHours()).padStart(2, '0');
          key = `${yr}-${mo}-${dy}T${hr}:00:00`;
        } else {
          const yr = d.getFullYear();
          const mo = String(d.getMonth() + 1).padStart(2, '0');
          const dy = String(d.getDate()).padStart(2, '0');
          key = `${yr}-${mo}-${dy}`;
        }

        if (!byTime[key]) {
          byTime[key] = {
            calls: 0,
            inputTokens: 0,
            outputTokens: 0,
            inputCost: 0,
            outputCost: 0,
            totalCost: 0
          };
        }
        const b = byTime[key];
        const callsCount = (c.calls_count !== undefined && c.calls_count !== null ? c.calls_count : 1);
        b.calls += callsCount;
        b.inputTokens += c.input_tokens || 0;
        b.outputTokens += c.output_tokens || 0;
        b.inputCost += c.input_cost || 0;
        b.outputCost += c.output_cost || 0;
        b.totalCost += c.total_cost || 0;
      });

      const sortedTimeKeys = Object.keys(byTime).sort();

      if (groupedContainer) {
        const timeLabel = currentGroupBy === 'hour' ? 'Hour Timestamp' : 'Day Date';
        groupedContainer.innerHTML = `
          <table style="width:100%;">
            <thead>
              <tr>
                <th>${timeLabel}</th>
                <th class="num">Calls</th>
                <th class="num">Input Tokens</th>
                <th class="num">Output Tokens</th>
                <th class="num">Input Cost ($)</th>
                <th class="num">Output Cost ($)</th>
                <th class="num">Total Cost ($)</th>
                <th class="num">Avg Cost/Call ($)</th>
              </tr>
            </thead>
            <tbody>
              ${sortedTimeKeys.map(k => {
                const b = byTime[k];
                const formattedTime = currentGroupBy === 'hour' ? formatShortDate(k) : k;
                const avgCost = b.calls > 0 ? (b.totalCost / b.calls) : 0;
                return `
                  <tr>
                    <td><b>${formattedTime}</b></td>
                    <td class="num">${formatNum(b.calls)}</td>
                    <td class="num">${formatNum(b.inputTokens)}</td>
                    <td class="num">${formatNum(b.outputTokens)}</td>
                    <td class="num">${formatCost(b.inputCost)}</td>
                    <td class="num">${formatCost(b.outputCost)}</td>
                    <td class="num" style="font-weight:600; color:var(--text-white)">${formatCost(b.totalCost)}</td>
                    <td class="num">${formatCost(avgCost)}</td>
                  </tr>
                `;
              }).join('')}
            </tbody>
          </table>
        `;
      }
    } else {
      if (groupedCard) groupedCard.style.display = 'none';
    }
  }

  /**
   * Render Gateway Status & Metrics
   */
  function renderProxyStatus(status) {
    if (!status) return;

    const isRunning = Boolean(status.running || status.health_ok);
    const pid = status.pid;
    const port = status.port || 9090;
    const upstream = status.upstream || (status.health && status.health.upstream) || 'https://llm.ai.e-infra.cz/v1';

    // 1. Header Proxy Status badge
    const headerDot = document.getElementById('proxyHeaderDot');
    const headerText = document.getElementById('proxyHeaderText');
    if (headerDot && headerText) {
      headerDot.className = `proxy-dot ${isRunning ? 'online' : 'offline'}`;
      headerText.textContent = isRunning ? `Proxy: ${port}` : 'Proxy: Offline';
    }

    // 2. Compute Active Concurrency & Queue (aggregating default + all enabled custom routes)
    let concurrencyStr = isRunning ? '0 / 4 (0)' : '—';
    let activeCount = 0;
    let maxCount = 4;
    let queuedCount = 0;

    if (status.health && status.health.limiters_summary) {
      const sum = status.health.limiters_summary;
      const def = sum.default || {};
      const defStats = def.stats || {};
      const defEnabled = def.enabled !== false;
      activeCount = defEnabled ? (defStats.active || 0) : 0;
      maxCount = defEnabled ? (defStats.max_concurrent || 4) : 0;
      queuedCount = defEnabled ? (defStats.queued || 0) : 0;

      const customRoutes = sum.routes || [];
      for (const r of customRoutes) {
        if (r.enabled !== false) {
          const st = r.stats || {};
          activeCount += (st.active || 0);
          maxCount += (st.max_concurrent || 0);
          queuedCount += (st.queued || 0);
        }
      }
      concurrencyStr = `${activeCount} / ${maxCount} (${queuedCount})`;
    } else if (status.health && status.health.rate_limiter) {
      const rl = status.health.rate_limiter;
      activeCount = rl.active || 0;
      maxCount = rl.max_concurrent || 4;
      queuedCount = rl.queued || 0;
      concurrencyStr = `${activeCount} / ${maxCount} (${queuedCount})`;
    }

    // 3. Header Active Concurrency badge
    const headerConcurrencyBadge = document.getElementById('headerConcurrencyBadge');
    const headerConcurrencyVal = document.getElementById('headerConcurrencyVal');
    if (headerConcurrencyVal) {
      headerConcurrencyVal.textContent = concurrencyStr;
    }
    if (headerConcurrencyBadge) {
      if (!isRunning) {
        headerConcurrencyBadge.className = 'header-concurrency-badge';
      } else if (queuedCount > 0) {
        headerConcurrencyBadge.className = 'header-concurrency-badge high-load';
      } else if (activeCount > 0) {
        headerConcurrencyBadge.className = 'header-concurrency-badge active-load';
      } else {
        headerConcurrencyBadge.className = 'header-concurrency-badge';
      }
    }

    // Render hover popover dropdown list with per-route concurrency & queues
    const dropdownList = document.getElementById('headerConcurrencyDropdownList');
    if (dropdownList) {
      let targetHtml = '';
      if (!isRunning) {
        targetHtml = '<div class="concurrency-dropdown-empty">Proxy Gateway is stopped.</div>';
      } else if (status.health && status.health.limiters_summary) {
        const sum = status.health.limiters_summary;
        const def = sum.default || {};
        const defStats = def.stats || {};
        const defActive = defStats.active || 0;
        const defMax = defStats.max_concurrent || 4;
        const defQueued = defStats.queued || 0;

        let rowsHtml = '';
        if (def.enabled !== false) {
          rowsHtml += `
            <div class="concurrency-item-row ${defQueued > 0 ? 'is-queued' : (defActive > 0 ? 'is-active' : '')}">
              <div class="concurrency-item-left">
                <div class="concurrency-item-name">${escapeHtml(def.name || 'Default Upstream')}</div>
                <div class="concurrency-item-pattern">${escapeHtml(def.upstream_url || '')}</div>
              </div>
              <div class="concurrency-item-right">
                ${def.is_cooling_down ? `<span class="concurrency-pill" style="background:#dc2626; color:white;" title="${escapeHtml(def.cooldown_reason || 'Circuit open')}">⏳ ${Math.ceil((def.cooldown_remaining_seconds || 0) / 60)}m</span>` : ''}
                ${def.circuit_state === 'HALF_OPEN' ? `<span class="concurrency-pill" style="background:#f59e0b; color:white;" title="Canary probe testing">🔬 Canary</span>` : ''}
                <span class="concurrency-pill ${defActive > 0 ? 'active' : ''}">${defActive} / ${defMax}</span>
                ${defQueued > 0 ? `<span class="concurrency-pill queued">Q: ${defQueued}</span>` : ''}
              </div>
            </div>
          `;
        }

        const customRoutes = (sum.routes || []).filter(r => r.enabled !== false);
        if (customRoutes.length > 0) {
          rowsHtml += customRoutes.map(r => {
            const st = r.stats || {};
            const rActive = st.active || 0;
            const rMax = st.max_concurrent || 4;
            const rQueued = st.queued || 0;
            return `
              <div class="concurrency-item-row ${rQueued > 0 ? 'is-queued' : (rActive > 0 ? 'is-active' : '')}">
                <div class="concurrency-item-left">
                  <div class="concurrency-item-name">${escapeHtml(r.name || 'Rule')}</div>
                  <div class="concurrency-item-pattern"><code>${escapeHtml(r.pattern || '')}</code> &bull; ${escapeHtml(r.upstream_url || '')}</div>
                </div>
                <div class="concurrency-item-right">
                  ${r.is_cooling_down ? `<span class="concurrency-pill" style="background:#dc2626; color:white;" title="${escapeHtml(r.cooldown_reason || 'Circuit open')}">⏳ ${Math.ceil((r.cooldown_remaining_seconds || 0) / 60)}m</span>` : ''}
                  ${r.circuit_state === 'HALF_OPEN' ? `<span class="concurrency-pill" style="background:#f59e0b; color:white;" title="Canary probe testing">🔬 Canary</span>` : ''}
                  <span class="concurrency-pill ${rActive > 0 ? 'active' : ''}">${rActive} / ${rMax}</span>
                  ${rQueued > 0 ? `<span class="concurrency-pill queued">Q: ${rQueued}</span>` : ''}
                </div>
              </div>
            `;
          }).join('');
        }

        if (!rowsHtml) {
          rowsHtml = '<div class="concurrency-dropdown-empty">No active upstream routes enabled.</div>';
        }

        targetHtml = rowsHtml;
      } else {
        targetHtml = `
          <div class="concurrency-item-row ${queuedCount > 0 ? 'is-queued' : (activeCount > 0 ? 'is-active' : '')}">
            <div class="concurrency-item-left">
              <div class="concurrency-item-name">Default Upstream</div>
              <div class="concurrency-item-pattern">${escapeHtml(upstream)}</div>
            </div>
            <div class="concurrency-item-right">
              <span class="concurrency-pill ${activeCount > 0 ? 'active' : ''}">${activeCount} / ${maxCount}</span>
              ${queuedCount > 0 ? `<span class="concurrency-pill queued">Q: ${queuedCount}</span>` : ''}
            </div>
          </div>
        `;
      }

      if (dropdownList.innerHTML !== targetHtml) {
        const prevScroll = dropdownList.scrollTop;
        dropdownList.innerHTML = targetHtml;
        dropdownList.scrollTop = prevScroll;
      }
    }

    // 4. Main Control Panel status badge
    const stateBadge = document.getElementById('proxyStateBadge');
    const stateText = document.getElementById('proxyStateText');
    if (stateBadge && stateText) {
      stateBadge.className = `proxy-badge ${isRunning ? 'online' : 'offline'}`;
      stateText.textContent = isRunning ? 'ONLINE' : 'STOPPED';
    }

    // 5. Metric items in Control Panel
    const pidEl = document.getElementById('proxyPidVal');
    if (pidEl) pidEl.textContent = isRunning && pid ? pid : (isRunning ? 'Active' : '—');

    const portEl = document.getElementById('proxyPortVal');
    if (portEl) portEl.textContent = port;

    const upstreamEl = document.getElementById('proxyUpstreamVal');
    if (upstreamEl) upstreamEl.textContent = upstream;

    const concurrencyEl = document.getElementById('proxyConcurrencyVal');
    if (concurrencyEl) {
      concurrencyEl.textContent = concurrencyStr;
    }

    // Token budget
    const budgetFill = document.getElementById('proxyTokenBudgetFill');
    const budgetText = document.getElementById('proxyTokenBudgetText');
    const renewalText = document.getElementById('proxyTokenRenewalText');
    if (budgetFill && budgetText) {
      const tb = (status.health && status.health.token_budget) || status.token_budget;
      if (tb && typeof tb.total_used === 'number') {
        const perc = tb.percentage_used || 0;
        budgetFill.style.width = `${Math.min(perc, 100)}%`;
        if (perc > 85) {
          budgetFill.className = 'token-budget-fill danger';
        } else if (perc > 60) {
          budgetFill.className = 'token-budget-fill warn';
        } else {
          budgetFill.className = 'token-budget-fill';
        }
        const usedVal = (tb.total_used || 0) / 1_000_000;
        const usedM = usedVal >= 10 ? usedVal.toFixed(1) : (usedVal > 0 ? usedVal.toFixed(2) : '0');
        const rawLimit = (tb.daily_limit !== null && tb.daily_limit !== undefined && !isNaN(Number(tb.daily_limit)))
          ? Number(tb.daily_limit)
          : 480_000_000;
        if (rawLimit === 0) {
          budgetText.textContent = `${usedM}M / ∞ (Unlimited)`;
        } else {
          const limitVal = rawLimit / 1_000_000;
          const limitM = limitVal % 1 === 0 ? limitVal.toFixed(0) : limitVal.toFixed(1);
          budgetText.textContent = `${usedM}M / ${limitM}M (${perc}%)`;
        }

        if (renewalText) {
          const resetSecs = (typeof tb.daily_reset_seconds === 'number' && tb.daily_reset_seconds > 0)
            ? tb.daily_reset_seconds
            : (typeof tb.full_reset_seconds === 'number' && tb.full_reset_seconds > 0
              ? tb.full_reset_seconds
              : (typeof tb.next_reset_seconds === 'number' && tb.next_reset_seconds > 0 ? tb.next_reset_seconds : 0));

          let timeStr = tb.daily_reset_formatted || tb.full_reset_formatted;
          if (!timeStr && resetSecs > 0) {
            const hrs = Math.floor(resetSecs / 3600);
            const mins = Math.floor((resetSecs % 3600) / 60);
            const secs = resetSecs % 60;
            if (hrs > 0) {
              timeStr = mins > 0 ? `${hrs}h ${mins}m` : `${hrs}h`;
            } else if (mins > 0) {
              timeStr = `${mins}m`;
            } else if (secs > 0) {
              timeStr = `< 1m`;
            } else {
              timeStr = `0m`;
            }
          }

          if (timeStr) {
            renewalText.textContent = `(resets in ${timeStr})`;
            renewalText.title = `Daily token quota resets at 00:00 UTC (in ${timeStr})`;
            renewalText.style.display = 'inline';
          } else {
            renewalText.textContent = '';
            renewalText.style.display = 'none';
          }
        }
      } else {
        budgetFill.style.width = '0%';
        const rawDefLimit = (status && status.token_limit !== null && status.token_limit !== undefined && !isNaN(Number(status.token_limit)))
          ? Number(status.token_limit)
          : 480_000_000;
        if (rawDefLimit === 0) {
          budgetText.textContent = isRunning ? '0 / ∞' : '—';
        } else {
          const defaultLimitVal = rawDefLimit / 1_000_000;
          const defaultLimitM = defaultLimitVal % 1 === 0 ? defaultLimitVal.toFixed(0) : defaultLimitVal.toFixed(1);
          budgetText.textContent = isRunning ? `0 / ${defaultLimitM}M (0%)` : '—';
        }
        if (renewalText) {
          renewalText.textContent = '';
          renewalText.style.display = 'none';
        }
      }
    }

    // Button states
    const startBtn = document.getElementById('proxyStartBtn');
    const stopBtn = document.getElementById('proxyStopBtn');
    const restartBtn = document.getElementById('proxyRestartBtn');

    if (startBtn) startBtn.disabled = isRunning;
    if (stopBtn) stopBtn.disabled = !isRunning;
    if (restartBtn) restartBtn.disabled = !isRunning;
  }

  /**
   * Render Proxy Execution Logs in Terminal
   */
  function renderProxyLogs(logsData, autoScroll = true) {
    const terminal = document.getElementById('proxyLogTerminal');
    if (!terminal) return;

    if (!logsData) {
      terminal.textContent = 'No logs available.';
      return;
    }

    if (logsData.error) {
      terminal.textContent = `Error reading logs: ${logsData.error}`;
      return;
    }

    const nextText = logsData.logs || 'No output recorded yet.';
    if (terminal.textContent !== nextText) {
      const prevScrollTop = terminal.scrollTop;
      terminal.textContent = nextText;
      if (autoScroll) {
        terminal.scrollTop = terminal.scrollHeight;
      } else {
        terminal.scrollTop = prevScrollTop;
      }
    } else if (autoScroll) {
      terminal.scrollTop = terminal.scrollHeight;
    }
  }

  /**
   * Show Notification Alert on Gateway Tab
   */
  function showProxyAlert(message, type = 'info', durationMs = 5000) {
    const alertEl = document.getElementById('proxyActionAlert');
    if (!alertEl) return;

    alertEl.className = `proxy-alert ${type}`;
    alertEl.textContent = message;
    alertEl.style.display = 'flex';

    if (durationMs > 0) {
      setTimeout(() => {
        if (alertEl.textContent === message) {
          alertEl.style.display = 'none';
        }
      }, durationMs);
    }
  }

  /**
   * Render Raw Log Status in Control Panel
   */
  function renderRawLogStatus(statusData) {
    const badge = document.getElementById('rawLogStateBadge');
    const stateText = document.getElementById('rawLogStateText');
    const filePathVal = document.getElementById('rawLogFilePathVal');
    const fileSizeVal = document.getElementById('rawLogFileSizeVal');
    const toggleBtn = document.getElementById('rawLogToggleBtn');
    const toggleBtnText = document.getElementById('rawLogToggleBtnText');

    if (!statusData) return;

    const isEnabled = Boolean(statusData.enabled);

    if (badge) {
      badge.className = `proxy-badge ${isEnabled ? 'online' : 'offline'}`;
    }
    if (stateText) {
      stateText.textContent = isEnabled ? 'RECORDING ACTIVE' : 'LOGGING OFF';
    }
    if (filePathVal) {
      filePathVal.textContent = statusData.rel_path || 'logger/payloads.jsonl';
    }
    if (fileSizeVal) {
      fileSizeVal.textContent = statusData.file_size_formatted || '0 B';
    }
    if (toggleBtn && toggleBtnText) {
      if (isEnabled) {
        toggleBtn.className = 'btn-proxy btn-stop';
        toggleBtnText.textContent = 'Disable Raw Logging';
      } else {
        toggleBtn.className = 'btn-proxy btn-start';
        toggleBtnText.textContent = 'Enable Raw Logging';
      }
    }
  }

  /**
   * Show Raw Log Action Alert in Control Panel
   */
  function showRawLogAlert(message, type = 'info', durationMs = 5000) {
    const alertEl = document.getElementById('rawLogActionAlert');
    if (!alertEl) return;

    alertEl.className = `proxy-alert ${type}`;
    alertEl.textContent = message;
    alertEl.style.display = 'flex';

    if (durationMs > 0) {
      setTimeout(() => {
        if (alertEl.textContent === message) {
          alertEl.style.display = 'none';
        }
      }, durationMs);
    }
  }

  return {
    formatNum,
    formatMs,
    formatTps,
    toLocalISOString,
    formatShortTime,
    formatShortDate,
    renderSummary,
    renderServerStatus,
    renderLiveNodesModalHtml,
    renderCrossCheck,
    renderHealth,
    renderCallsTable,
    renderModelTable,
    renderGroupedTable,
    bindDropdownToggle,
    setupCustomDropdown,
    setupRouteDropdown,
    renderPerformanceAnalyzer,
    formatCost,
    renderCostSummary,
    renderCostTables,
    renderProxyStatus,
    renderProxyLogs,
    showProxyAlert,
    renderRawLogStatus,
    showRawLogAlert,
    getModelClass,
    escapeHtml
  };
})();

if (typeof module !== 'undefined' && module.exports) {
  module.exports = UI;
}
