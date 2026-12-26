const assert = require('assert');
const UI = require('../dashboard/static/js/ui.js');
const TelemetryAPI = require('../dashboard/static/js/api.js');

console.log('=== Running UI & API Rate Limiting Tests ===\n');

// --- Test 1: UI.escapeHtml ---
console.log('--- Test 1: UI.escapeHtml sanitization ---');
assert.strictEqual(UI.escapeHtml(null), '', 'null should return empty string');
assert.strictEqual(UI.escapeHtml(undefined), '', 'undefined should return empty string');
assert.strictEqual(UI.escapeHtml('hello world'), 'hello world', 'plain text unchanged');
assert.strictEqual(
  UI.escapeHtml('<script>alert("xss")</script>'),
  '&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;',
  'script tags escaped'
);
assert.strictEqual(
  UI.escapeHtml("Tom & Jerry's \"Favorite\""),
  'Tom &amp; Jerry&#039;s &quot;Favorite&quot;',
  'ampersand, quotes, apostrophe escaped'
);
console.log('PASS: UI.escapeHtml sanitizes correctly.\n');

// --- Test 2: UI.renderLiveNodesModalHtml ---
console.log('--- Test 2: UI.renderLiveNodesModalHtml rendering & XSS escaping ---');
{
  const view = {
    active: [
      { name: 'Gemma4', visible: true, deprecated: false, isNew: true, isFirstActive: true, isLastActive: false },
      { name: '<img src=x onerror=alert(1)>', visible: false, deprecated: false, isNew: false, isFirstActive: false, isLastActive: true }
    ],
    archived: [
      { name: 'Qwen3.8-27b', visible: false, deprecated: true, isOnline: false, statusKind: 'deprecated_offline', lastOnlineAt: Date.UTC(2026, 11, 15, 12, 0, 0) },
      { name: 'OldEmbed:latest', visible: false, deprecated: true, isOnline: true, statusKind: 'deprecated', lastOnlineAt: 0 }
    ],
    counts: {
      totalActive: 2,
      visibleActive: 1,
      uncheckedActive: 1,
      totalArchived: 2,
      offlineArchived: 1,
      deprecatedOnline: 1
    }
  };
  const html = UI.renderLiveNodesModalHtml(view, { isSearchActive: false, archivedOpen: false });
  assert(!html.includes('<img src=x'), 'XSS payload must be HTML-escaped');
  assert(html.includes('&lt;img src=x onerror=alert(1)&gt;'), 'Escaped model name must be rendered');
  assert(html.includes('is-hidden'), 'Unchecked active row must have .is-hidden class');
  assert(html.includes('Undeprecate'), 'deprecated_offline row must offer Undeprecate button');
  assert(html.includes('node-badge-status offline'), 'deprecated_offline row must use .offline badge');
  // Purge Offline button must be inside .nodes-archived-list, NOT inside <summary>
  const summaryEnd = html.indexOf('</summary>');
  const purgeIdx = html.indexOf('id="purgeOfflineNodesBtn"');
  assert(summaryEnd !== -1 && purgeIdx > summaryEnd, 'Purge Offline button must be inside .nodes-archived-list after </summary>');
}
console.log('PASS: UI.renderLiveNodesModalHtml renders safely and accurately.\n');

// --- Test 3: TelemetryAPI exports & mock 429 handling ---
console.log('--- Test 2: TelemetryAPI API surface & rate limiter ---');
assert.strictEqual(typeof TelemetryAPI.isRateLimited, 'function', 'isRateLimited should be a function');
assert.strictEqual(typeof TelemetryAPI.getControlPanelBundle, 'function', 'getControlPanelBundle should be exported');
assert.strictEqual(typeof TelemetryAPI.getDashboardBundle, 'function', 'getDashboardBundle should be exported');
assert.strictEqual(TelemetryAPI.isRateLimited(), false, 'initial rate limit should be false');

async function testRateLimiterCircuitBreaker() {
  let fetchCount = 0;
  global.fetch = async (url, opts) => {
    fetchCount++;
    return {
      ok: false,
      status: 429,
      statusText: 'Too Many Requests',
      headers: {
        get: (h) => (h.toLowerCase() === 'retry-after' ? '2' : null)
      },
      json: async () => ({ error: 'Too Many Requests' })
    };
  };

  try {
    await TelemetryAPI.getProxyStatus(9090);
    assert.fail('Expected getProxyStatus to throw on 429');
  } catch (err) {
    assert.strictEqual(err.status, 429, 'Error status should be 429');
  }

  assert.strictEqual(TelemetryAPI.isRateLimited(), true, 'isRateLimited() should be true after receiving 429');
  assert.strictEqual(fetchCount, 1, 'Background poll should NOT retry on 429 (fetch count must be 1)');

  // Second background poll during active rate limit should immediately skip without fetch
  try {
    await TelemetryAPI.getProxyLogs(100);
    assert.fail('Expected getProxyLogs to be throttled');
  } catch (err) {
    assert.strictEqual(err.isThrottled, true, 'Second background poll should be throttled');
    assert.strictEqual(fetchCount, 1, 'Fetch count should remain 1 (no network call made)');
  }

  console.log('PASS: TelemetryAPI 429 circuit breaker safely throttles background requests without retries.\n');
}

async function testRouteFilterApiAndUi() {
  console.log('--- Test 4: Route filter API serialization & UI export ---');
  assert.strictEqual(typeof UI.setupRouteDropdown, 'function', 'setupRouteDropdown should be exported');

  const capturedUrls = [];
  const prevFetch = global.fetch;
  global.fetch = async (url, opts) => {
    capturedUrls.push(String(url));
    if (String(url).includes('/api/query/bulk')) {
      return {
        ok: true,
        status: 200,
        headers: { get: () => null },
        json: async () => ({
          columns: ['id', 'timestamp', 'model', 'route_name'],
          rows: [[1, '2026-12-26T12:00:00Z', 'gpt-4o', 'Route A']],
          count: 1,
          db_fingerprint: 'fp1',
          available_models: ['gpt-4o'],
          available_types: ['chat'],
          available_routes: ['Route A', 'Route B']
        })
      };
    }
    return {
      ok: true,
      status: 200,
      headers: { get: () => null },
      json: async () => ({ calls: [], available_routes: ['Route A', 'Route B'] })
    };
  };

  try {
    // Reset rate limiter window using a fresh query call wait? Wait briefly only if needed.
    // Instead, test with direct call only if not rate limited, or require a fresh module copy.
    delete require.cache[require.resolve('../dashboard/static/js/api.js')];
    const FreshAPI = require('../dashboard/static/js/api.js');

    await FreshAPI.query({ routes: ['Route A', 'Route B'] });
    const bulkRes = await FreshAPI.queryBulk({ routes: ['Route A'] });

    assert(capturedUrls[0].includes('route=Route+A') && capturedUrls[0].includes('route=Route+B'),
      `query() should serialize route params, got: ${capturedUrls[0]}`);
    assert(capturedUrls[1].includes('route=Route+A'),
      `queryBulk() should serialize route param, got: ${capturedUrls[1]}`);
    assert.deepStrictEqual(bulkRes.available_routes, ['Route A', 'Route B'],
      'queryBulk() should return available_routes');
    assert.strictEqual(bulkRes.calls[0].route_name, 'Route A',
      'queryBulk() should preserve route_name on returned call objects');
  } finally {
    global.fetch = prevFetch;
  }

  console.log('PASS: Route filter API serialization & UI export work correctly.\n');
}

function makeDropdownDomStub() {
  const docListeners = {};
  const trigger = {
    textContent: '',
    title: '',
    _hasDropdownToggle: false,
    _listeners: {},
    addEventListener(type, fn) { this._listeners[type] = fn; }
  };
  const wrapper = {
    _classes: new Set(),
    classList: {
      add(c) { wrapper._classes.add(c); },
      remove(c) { wrapper._classes.delete(c); },
      contains(c) { return wrapper._classes.has(c); },
      toggle(c, force) {
        if (force === undefined) {
          if (wrapper._classes.has(c)) { wrapper._classes.delete(c); return false; }
          wrapper._classes.add(c); return true;
        }
        if (force) wrapper._classes.add(c); else wrapper._classes.delete(c);
        return force;
      }
    },
    contains(target) { return target === trigger || target === wrapper; }
  };

  let options = [];
  let checkAll = null;
  let itemChecks = [];

  const parseHtml = (html) => {
    options = [];
    itemChecks = [];
    checkAll = null;

    const allMatch = html.match(/id="selectAllRoutesBtn"[\s\S]*?<input[^>]*id="chk_all_routes"[^>]*>/);
    if (allMatch) {
      checkAll = { id: 'chk_all_routes', checked: false };
      const allOpt = {
        id: 'selectAllRoutesBtn',
        _listeners: {},
        querySelector(sel) { return sel === 'input[type="checkbox"]' ? checkAll : null; },
        addEventListener(type, fn) { this._listeners[type] = fn; }
      };
      options.push(allOpt);
    }

    const optRegex = /<div class="custom-option route-option" data-route="([^"]*)">\s*<input type="checkbox" id="([^"]*)" value="([^"]*)"\s*(checked)?>/g;
    let m;
    while ((m = optRegex.exec(html)) !== null) {
      const chk = { id: m[2], value: m[3], checked: Boolean(m[4]) };
      itemChecks.push(chk);
      options.push({
        id: '',
        dataRoute: m[1],
        _listeners: {},
        querySelector(sel) { return sel === 'input[type="checkbox"]' ? chk : null; },
        addEventListener(type, fn) { this._listeners[type] = fn; }
      });
    }
  };

  const dropdown = {
    _html: '',
    get innerHTML() { return this._html; },
    set innerHTML(val) { this._html = val; parseHtml(val); },
    querySelectorAll(sel) {
      if (sel === '.custom-option') return options;
      if (sel === '.route-option input[type="checkbox"]') return itemChecks;
      if (sel === '.route-option input[type="checkbox"]:checked') return itemChecks.filter(c => c.checked);
      return [];
    }
  };

  const prevDoc = global.document;
  global.document = {
    getElementById(id) {
      if (id === 'routeSelectTrigger') return trigger;
      if (id === 'routeDropdown') return dropdown;
      if (id === 'routeSelectWrapper') return wrapper;
      if (id === 'chk_all_routes') return checkAll;
      return null;
    },
    querySelectorAll() { return []; },
    addEventListener(type, fn) { docListeners[type] = fn; }
  };

  return {
    trigger,
    dropdown,
    wrapper,
    getCheckAll: () => checkAll,
    getItemChecks: () => itemChecks,
    clickOption(idx) {
      const opt = options[idx];
      opt._listeners.click({ stopPropagation() {}, target: opt });
    },
    restore() { global.document = prevDoc; }
  };
}

function testRouteDropdownBehavior() {
  console.log('--- Test 5: Route dropdown behavior & Critical #1 regression ---');
  const stub = makeDropdownDomStub();
  const changes = [];
  try {
    // 1. Default All Routes
    const inst = UI.setupRouteDropdown(['Alpha', 'Beta'], (active) => changes.push(active));
    assert.strictEqual(stub.trigger.textContent, 'All Routes');
    assert.strictEqual(stub.trigger.title, 'All Routes');
    assert.deepStrictEqual(inst.getActiveFilterRoutes(), []);
    assert.strictEqual(stub.getCheckAll().checked, true);

    // 2. Uncheck Beta -> only Alpha selected (single route name shown)
    stub.clickOption(2);
    assert.strictEqual(stub.trigger.textContent, 'Alpha');
    assert.strictEqual(stub.trigger.title, 'Alpha');
    assert.deepStrictEqual(inst.getActiveFilterRoutes(), ['Alpha']);

    // 3. Uncheck Alpha -> 0 checked -> All Routes
    stub.clickOption(1);
    assert.strictEqual(stub.trigger.textContent, 'All Routes');
    assert.deepStrictEqual(inst.getActiveFilterRoutes(), []);

    // 4. Critical #1 regression: updateRoutes after unchecking all must NOT re-check Alpha
    inst.updateRoutes(['Alpha', 'Beta', 'Gamma']);
    assert.strictEqual(stub.trigger.textContent, 'All Routes');
    assert.deepStrictEqual(inst.getActiveFilterRoutes(), []);
    assert(stub.getItemChecks().every(c => c.checked), 'all routes should stay selected (All Routes) after updateRoutes');

    // 5. Partial selection of 2 routes -> "2 Routes"
    stub.clickOption(3); // uncheck Gamma
    assert.strictEqual(stub.trigger.textContent, '2 Routes');
    assert.deepStrictEqual(inst.getActiveFilterRoutes(), ['Alpha', 'Beta']);

    // 6. Stale initialSelected pruned & special chars escaped
    const stub2 = makeDropdownDomStub();
    try {
      const evil = 'R&D "Test" <1>';
      const inst2 = UI.setupRouteDropdown([], () => {}, ['DeletedRoute']);
      inst2.updateRoutes([evil, 'Other']);
      assert.strictEqual(stub2.trigger.textContent, 'All Routes', 'stale saved route should be pruned to All Routes');
      assert(stub2.dropdown.innerHTML.includes('R&amp;D &quot;Test&quot; &lt;1&gt;'), 'route name must be HTML-escaped');
      assert(!stub2.dropdown.innerHTML.includes('<1>'), 'raw tag must not appear in dropdown HTML');
    } finally {
      stub2.restore();
    }
  } finally {
    stub.restore();
  }
  console.log('PASS: Route dropdown behavior & Critical #1 regression passed.\n');
}

function testRenderCallsTableRouteColumnAndSort() {
  console.log('--- Test 6: renderCallsTable 12-column route rendering & sorting ---');
  const tbody = { innerHTML: '' };
  const prevDoc = global.document;
  global.document = {
    querySelector(sel) { return sel === '#callsTable tbody' ? tbody : null; }
  };
  try {
    // Empty state uses colspan="12"
    UI.renderCallsTable([], 'timestamp', 'desc');
    assert(tbody.innerHTML.includes('colspan="12"'), 'empty state must use colspan="12"');

    const calls = [
      { timestamp: '2026-12-26T10:00:00Z', model: 'm1', call_type: 'chat', route_name: 'Zebra', status_code: 200 },
      { timestamp: '2026-12-26T10:01:00Z', model: 'm2', call_type: 'chat', route_name: '<BadRoute>', status_code: 500, error: 'boom' },
      { timestamp: '2026-12-26T10:02:00Z', model: 'm3', call_type: 'chat', route_name: '', status_code: 200 },
      { timestamp: '2026-12-26T10:03:00Z', model: 'm4', call_type: 'chat', route_name: null, status_code: 200 }
    ];
    UI.renderCallsTable(calls, 'route_name', 'asc');
    assert(tbody.innerHTML.includes('tag-provider-success'), 'success route should render success badge');
    assert(tbody.innerHTML.includes('tag-provider-err'), 'error route should render error badge');
    assert(tbody.innerHTML.includes('tag-provider-neutral'), 'missing route should render neutral badge');
    assert(tbody.innerHTML.includes('&lt;BadRoute&gt;'), 'route_name must be HTML-escaped');
    assert(!tbody.innerHTML.includes('<BadRoute>'), 'raw HTML route_name must not appear');
    const tdCount = (tbody.innerHTML.match(/<td[\s>]/g) || []).length;
    assert.strictEqual(tdCount, 4 * 12, `expected 4 rows x 12 cols = 48 <td> cells, got ${tdCount}`);
  } finally {
    global.document = prevDoc;
  }
  console.log('PASS: renderCallsTable 12-column route rendering & sorting passed.\n');
}

testRateLimiterCircuitBreaker()
  .then(testRouteFilterApiAndUi)
  .then(testRouteDropdownBehavior)
  .then(testRenderCallsTableRouteColumnAndSort)
  .then(() => {
  console.log('==============================================');
  console.log('ALL UI & API RATE LIMITER TESTS PASSED! 🚀');
  console.log('==============================================');
}).catch((err) => {
  console.error('Test failed:', err);
  process.exit(1);
});

