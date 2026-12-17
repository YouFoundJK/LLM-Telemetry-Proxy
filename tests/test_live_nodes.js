const assert = require('assert');
const LiveNodes = require('../dashboard/static/js/live_nodes.js');

console.log('=== Running Live Model Nodes Lifecycle Tests ===\n');

const DAY_MS = 24 * 60 * 60 * 1000;
const BASE_NOW = Date.UTC(2026, 11, 17, 17, 0, 0);

// 1. Legacy migration & auto-pruning of retired/archived models
console.log('--- Test 1: Legacy migration & auto-pruning ---');
{
  const legacySaved = [
    { name: 'LAGUNA-S2.1', visible: false },
    { name: 'MUSE-GLIMMER', visible: true },
    { name: '2ADIXARK/QWEN3.8-27B-NVFP4', visible: true },
    { name: 'BEAM', visible: false },
    { name: 'kimi-k3', visible: true },
    { name: 'gemma4', visible: false },
    { name: 'Gemma4', visible: true }, // duplicate case variant -> should keep first occurrence
    { name: 'Glm-5.3', visible: true },
    { name: '', visible: true },
    null
  ];

  const serverStatus = {
    models: [
      { name: 'Gemma4' },
      { name: 'Glm-5.3' },
      { name: 'Deepseek-v4.1-flash' }
    ],
    down_models: [],
    archived_models: ['Kimi-k3']
  };

  const res = LiveNodes.reconcileConfig(legacySaved, serverStatus, BASE_NOW);
  assert.strictEqual(res.changed, true);
  assert.deepStrictEqual(
    res.config.map(n => n.name),
    ['Deepseek-v4.1-flash', 'Gemma4', 'Glm-5.3'],
    'Newly launched model must be prepended at index 0, retired/archived pruned, existing order preserved'
  );
  // First duplicate 'gemma4' had visible: false
  assert.strictEqual(res.config[1].visible, false);
  // Second existing 'Glm-5.3' had visible: true
  assert.strictEqual(res.config[2].visible, true);
  // Newly added model is visible & marked NEW
  assert.strictEqual(res.config[0].visible, true);
  assert.strictEqual(res.config[0].addedAt, BASE_NOW);
  assert(res.stats.pruned.includes('LAGUNA-S2.1'));
  assert(res.stats.pruned.includes('MUSE-GLIMMER'));
  assert(res.stats.pruned.includes('2ADIXARK/QWEN3.8-27B-NVFP4'));
  assert(res.stats.pruned.includes('BEAM'));
  assert(res.stats.pruned.includes('kimi-k3'));
}
console.log('PASS: Legacy migration & auto-pruning.\n');

// 2. Down models within 7-day grace period survive, then auto-prune after 7 days
console.log('--- Test 2: Down models 7-day grace window ---');
{
  const twoDaysAgoIso = new Date(BASE_NOW - 2 * DAY_MS).toISOString();
  const tenDaysAgoIso = new Date(BASE_NOW - 10 * DAY_MS).toISOString();

  const saved = [
    { name: 'Gemma4', visible: true, deprecated: false, lastOnlineAt: BASE_NOW - 1 * DAY_MS, addedAt: 0 },
    { name: 'Qwen3.8-27b', visible: true, deprecated: false, lastOnlineAt: BASE_NOW - 2 * DAY_MS, addedAt: 0 },
    { name: 'OldDownModel', visible: true, deprecated: false, lastOnlineAt: BASE_NOW - 10 * DAY_MS, addedAt: 0 }
  ];

  const statusWithDown = {
    models: [{ name: 'Gemma4' }],
    down_models: [
      { name: 'Qwen3.8-27b', status: 'down', last_seen: twoDaysAgoIso },
      { name: 'OldDownModel', status: 'down', last_seen: tenDaysAgoIso }
    ],
    archived_models: []
  };

  const res1 = LiveNodes.reconcileConfig(saved, statusWithDown, BASE_NOW);
  assert.deepStrictEqual(res1.config.map(n => n.name), ['Gemma4', 'Qwen3.8-27b']);

  // In modal partitioning, Qwen3.8-27b is in archived drawer as offline
  const view1 = LiveNodes.partitionForModal(res1.config, statusWithDown, '', BASE_NOW);
  assert.deepStrictEqual(view1.active.map(n => n.name), ['Gemma4']);
  assert.deepStrictEqual(view1.archived.map(n => ({ name: n.name, statusKind: n.statusKind })), [
    { name: 'Qwen3.8-27b', statusKind: 'offline' }
  ]);

  // When Qwen3.8-27b comes back online, it returns in its exact saved position & visibility
  const statusRecovered = {
    models: [{ name: 'Gemma4' }, { name: 'Qwen3.8-27b' }],
    down_models: [],
    archived_models: []
  };
  const res2 = LiveNodes.reconcileConfig(res1.config, statusRecovered, BASE_NOW + 1000);
  assert.deepStrictEqual(res2.config.map(n => n.name), ['Gemma4', 'Qwen3.8-27b']);
  assert.strictEqual(res2.config[1].visible, true);
}
console.log('PASS: Down models grace window & recovery.\n');

// 3. Empty/outage response never prunes anything
console.log('--- Test 3: Empty / outage safety guard ---');
{
  const saved = [
    { name: 'Gemma4', visible: true, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 },
    { name: 'Glm-5.3', visible: false, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 }
  ];
  const emptyRes = LiveNodes.reconcileConfig(saved, { models: [], down_models: [], archived_models: [] }, BASE_NOW);
  assert.strictEqual(emptyRes.changed, false);
  assert.strictEqual(emptyRes.config.length, 2);

  const nullRes = LiveNodes.reconcileConfig(saved, null, BASE_NOW);
  assert.strictEqual(nullRes.changed, false);
  assert.strictEqual(nullRes.config.length, 2);
}
console.log('PASS: Outage safety guard.\n');

// 4. Initial bootstrap vs subsequent discovery NEW badge & TTL
console.log('--- Test 4: Initial bootstrap vs subsequent NEW discovery ---');
{
  const initialStatus = {
    models: [{ name: 'Alpha' }, { name: 'Beta' }],
    down_models: [],
    archived_models: []
  };
  const boot = LiveNodes.reconcileConfig(null, initialStatus, BASE_NOW);
  assert.deepStrictEqual(boot.config.map(n => n.name), ['Alpha', 'Beta']);
  assert.strictEqual(boot.config[0].addedAt, 0);
  assert.strictEqual(boot.config[1].addedAt, 0);

  const viewBoot = LiveNodes.partitionForModal(boot.config, initialStatus, '', BASE_NOW);
  assert.strictEqual(viewBoot.active[0].isNew, false);

  // Later discovery prepends New1, New2 at top
  const nextStatus = {
    models: [{ name: 'Alpha' }, { name: 'New1' }, { name: 'Beta' }, { name: 'New2' }],
    down_models: [],
    archived_models: []
  };
  const updated = LiveNodes.reconcileConfig(boot.config, nextStatus, BASE_NOW + 5000);
  assert.deepStrictEqual(updated.config.map(n => n.name), ['New1', 'New2', 'Alpha', 'Beta']);

  const viewFresh = LiveNodes.partitionForModal(updated.config, nextStatus, '', BASE_NOW + 10000);
  assert.strictEqual(viewFresh.active[0].isNew, true);
  assert.strictEqual(viewFresh.active[1].isNew, true);
  assert.strictEqual(viewFresh.active[2].isNew, false);

  // Expires after 24h
  const viewExpired = LiveNodes.partitionForModal(updated.config, nextStatus, '', BASE_NOW + 5000 + LiveNodes.NEW_BADGE_TTL_MS + 1);
  assert.strictEqual(viewExpired.active[0].isNew, false);
}
console.log('PASS: Initial bootstrap vs NEW discovery.\n');

// 5. Deprecate, Deprecate Unchecked, Restore (to index 0), Remove, Purge Offline
console.log('--- Test 5: Deprecate, Restore, Remove, Purge Offline ---');
{
  const online = ['A', 'B', 'C', 'D'];
  let cfg = [
    { name: 'A', visible: true, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 },
    { name: 'B', visible: false, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 },
    { name: 'C', visible: false, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 },
    { name: 'DownOne', visible: true, deprecated: false, lastOnlineAt: BASE_NOW - 1000, addedAt: 0 },
    { name: 'D', visible: true, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 }
  ];

  const depUnchecked = LiveNodes.deprecateUnchecked(cfg, online);
  assert.strictEqual(depUnchecked.count, 2);
  cfg = depUnchecked.config;
  assert.strictEqual(cfg.find(n => n.name === 'B').deprecated, true);
  assert.strictEqual(cfg.find(n => n.name === 'B').visible, false);
  assert.strictEqual(cfg.find(n => n.name === 'C').deprecated, true);
  assert.strictEqual(cfg.find(n => n.name === 'DownOne').deprecated, false, 'Offline down node should not be deprecated by deprecateUnchecked');

  // Restore B -> moves to index 0 with visible: true
  cfg = LiveNodes.restoreNode(cfg, 'b');
  assert.strictEqual(cfg[0].name, 'B');
  assert.strictEqual(cfg[0].deprecated, false);
  assert.strictEqual(cfg[0].visible, true);

  // Purge offline -> removes DownOne
  const purged = LiveNodes.purgeOfflineNodes(cfg, online);
  assert.strictEqual(purged.count, 1);
  assert.strictEqual(purged.config.some(n => n.name === 'DownOne'), false);

  // Deprecate & remove single node
  cfg = LiveNodes.deprecateNode(purged.config, 'D');
  assert.strictEqual(cfg.find(n => n.name === 'D').deprecated, true);
  cfg = LiveNodes.removeNode(cfg, 'D');
  assert.strictEqual(cfg.some(n => n.name === 'D'), false);
}
console.log('PASS: Deprecate, Restore, Remove, Purge Offline.\n');

// 6. Reordering skips cleanly over interleaved deprecated/offline entries
console.log('--- Test 6: Reordering over interleaved deprecated/offline items ---');
{
  const online = ['First', 'Second', 'Third'];
  let cfg = [
    { name: 'First', visible: true, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 },
    { name: 'DeprecatedMid', visible: false, deprecated: true, lastOnlineAt: BASE_NOW, addedAt: 0 },
    { name: 'DownMid', visible: true, deprecated: false, lastOnlineAt: BASE_NOW - 1000, addedAt: 0 },
    { name: 'Second', visible: true, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 },
    { name: 'Third', visible: true, deprecated: false, lastOnlineAt: BASE_NOW, addedAt: 0 }
  ];

  // Move Second up -> skips DeprecatedMid & DownMid, lands ahead of First
  cfg = LiveNodes.moveActiveNode(cfg, 'Second', 'up', online);
  assert.deepStrictEqual(
    LiveNodes.getVisibleOnlineModels(online.map(name => ({ name })), cfg).map(m => m.name),
    ['Second', 'First', 'Third']
  );

  // Move Second down -> returns after First
  cfg = LiveNodes.moveActiveNode(cfg, 'Second', 'down', online);
  assert.deepStrictEqual(
    LiveNodes.getVisibleOnlineModels(online.map(name => ({ name })), cfg).map(m => m.name),
    ['First', 'Second', 'Third']
  );

  // Move Third to top -> lands at index 0
  cfg = LiveNodes.moveActiveNode(cfg, 'Third', 'top', online);
  assert.strictEqual(cfg[0].name, 'Third');

  // Drag First after Second
  cfg = LiveNodes.reorderActiveNode(cfg, 'First', 'Second', true, online);
  assert.deepStrictEqual(
    LiveNodes.getVisibleOnlineModels(online.map(name => ({ name })), cfg).map(m => m.name),
    ['Third', 'Second', 'First']
  );
}
console.log('PASS: Reordering skips interleaved non-active rows.\n');

// 7. getVisibleOnlineModels handles > 1000 items & excludes deprecated
console.log('--- Test 7: getVisibleOnlineModels scale & deprecated exclusion ---');
{
  const serverModels = [];
  const cfg = [];
  for (let i = 0; i < 1200; i++) {
    const name = `Model-${i}`;
    serverModels.push({ name });
    cfg.push({
      name,
      visible: i !== 500,
      deprecated: i === 1000,
      lastOnlineAt: BASE_NOW,
      addedAt: 0
    });
  }
  // Flip order of last two items
  const tmp = cfg[1198];
  cfg[1198] = cfg[1199];
  cfg[1199] = tmp;

  const visible = LiveNodes.getVisibleOnlineModels(serverModels, cfg);
  assert.strictEqual(visible.length, 1198);
  assert.strictEqual(visible[visible.length - 2].name, 'Model-1199');
  assert.strictEqual(visible[visible.length - 1].name, 'Model-1198');
}
console.log('PASS: getVisibleOnlineModels scale & ordering.\n');

// 8. Steady-state polling avoids localStorage write churn & null vs [] onlineNames behavior
console.log('--- Test 8: Steady-state poll idempotency & null vs [] onlineNames ---');
{
  const initialStatus = {
    models: [{ name: 'Alpha' }, { name: 'Beta' }],
    down_models: [],
    archived_models: []
  };
  const boot = LiveNodes.reconcileConfig(null, initialStatus, BASE_NOW);
  assert.strictEqual(boot.changed, true);

  // 30s later -> no changes (changed === false, zero localStorage churn)
  const poll30s = LiveNodes.reconcileConfig(boot.config, initialStatus, BASE_NOW + 30000);
  assert.strictEqual(poll30s.changed, false);
  assert.strictEqual(poll30s.config[0].lastOnlineAt, BASE_NOW);

  // 61 minutes later -> lastOnlineAt refreshes cleanly
  const poll61m = LiveNodes.reconcileConfig(boot.config, initialStatus, BASE_NOW + LiveNodes.LAST_ONLINE_SYNC_INTERVAL_MS + 60000);
  assert.strictEqual(poll61m.changed, true);
  assert.strictEqual(poll61m.config[0].lastOnlineAt, BASE_NOW + LiveNodes.LAST_ONLINE_SYNC_INTERVAL_MS + 60000);

  // Sync-off / no snapshot (`onlineNames = null`): actions still operate on all non-deprecated saved nodes
  let offlineCfg = LiveNodes.setAllActiveVisibility(boot.config, null, false);
  assert.strictEqual(offlineCfg.every(n => !n.visible), true);
  offlineCfg = LiveNodes.moveActiveNode(offlineCfg, 'Beta', 'top', null);
  assert.strictEqual(offlineCfg[0].name, 'Beta');
  const depNull = LiveNodes.deprecateUnchecked(offlineCfg, null);
  assert.strictEqual(depNull.count, 2);

  // Live snapshot where 0 models are online (`onlineNames = []`): active-only mutations are no-ops
  const zeroOnlineShow = LiveNodes.setAllActiveVisibility(boot.config, [], false);
  assert.deepStrictEqual(zeroOnlineShow, boot.config);
  const zeroOnlineMove = LiveNodes.moveActiveNode(boot.config, 'Beta', 'top', []);
  assert.deepStrictEqual(zeroOnlineMove, boot.config);
  const zeroOnlineDep = LiveNodes.deprecateUnchecked(boot.config, []);
  assert.strictEqual(zeroOnlineDep.count, 0);
}
console.log('PASS: Steady-state poll idempotency & null vs [] onlineNames.\n');

// 9. Math.max down_models last_seen, legacy down grace, deprecated_offline restore, & corrupt array cleanup
console.log('--- Test 9: Math.max down last_seen, legacy down grace, deprecated_offline restore ---');
{
  const eightDaysAgo = BASE_NOW - 8 * DAY_MS;
  const tenMinAgoIso = new Date(BASE_NOW - 10 * 60 * 1000).toISOString();

  // Model was last seen by THIS browser 8 days ago, but went down only 10 minutes ago upstream -> MUST NOT prune
  const staleBrowserSaved = [
    { name: 'Gemma4', visible: true, deprecated: false, lastOnlineAt: eightDaysAgo, addedAt: 0 },
    { name: 'RecentlyDown', visible: true, deprecated: false, lastOnlineAt: eightDaysAgo, addedAt: 0 },
    { name: 'LegacyDownNoLastSeen', visible: true, deprecated: false, lastOnlineAt: 0, addedAt: 0 },
    { name: 'LegacyVanished', visible: true, deprecated: false, lastOnlineAt: 0, addedAt: 0 }
  ];
  const status9 = {
    models: [{ name: 'Gemma4' }],
    down_models: [
      { name: 'RecentlyDown', status: 'down', last_seen: tenMinAgoIso },
      { name: 'LegacyDownNoLastSeen', status: 'down', last_seen: '' }
    ],
    archived_models: []
  };

  const res9 = LiveNodes.reconcileConfig(staleBrowserSaved, status9, BASE_NOW);
  assert.deepStrictEqual(
    res9.config.map(n => n.name),
    ['Gemma4', 'RecentlyDown', 'LegacyDownNoLastSeen'],
    'RecentlyDown (10m ago) and LegacyDownNoLastSeen (explicitly down, clock starts nowMs) survive; LegacyVanished is pruned'
  );
  assert.strictEqual(res9.config.find(n => n.name === 'RecentlyDown').lastOnlineAt, Date.parse(tenMinAgoIso));
  assert.strictEqual(res9.config.find(n => n.name === 'LegacyDownNoLastSeen').lastOnlineAt, BASE_NOW);
  assert.deepStrictEqual(res9.stats.pruned, ['LegacyVanished']);

  // deprecated_offline can be undeprecated via restoreNode and stays offline until back online
  let depOffline = LiveNodes.deprecateNode(res9.config, 'RecentlyDown');
  const viewDepOffline = LiveNodes.partitionForModal(depOffline, status9, '', BASE_NOW);
  assert.strictEqual(viewDepOffline.archived[0].statusKind, 'deprecated_offline');
  assert.strictEqual(viewDepOffline.archived[0].deprecated, true);

  depOffline = LiveNodes.restoreNode(depOffline, 'RecentlyDown');
  assert.strictEqual(depOffline[0].deprecated, false);
  assert.strictEqual(depOffline[0].visible, true);

  // Corrupt array in localStorage cleans up with changed: true even on empty/outage payload
  const corruptRes = LiveNodes.reconcileConfig([null, { name: '' }], null, BASE_NOW);
  assert.strictEqual(corruptRes.changed, true);
  assert.deepStrictEqual(corruptRes.config, []);
}
console.log('PASS: Math.max down last_seen, legacy down grace, deprecated_offline restore.\n');

console.log('==============================================');
console.log('ALL LIVE NODES TESTS PASSED! 🚀');
// 9. Math.max down_models last_seen, legacy down grace, deprecated_offline restore, & corrupt array cleanup
console.log('--- Test 9: Math.max down last_seen, legacy down grace, deprecated_offline restore ---');
{
  const eightDaysAgo = BASE_NOW - 8 * DAY_MS;
  const tenMinAgoIso = new Date(BASE_NOW - 10 * 60 * 1000).toISOString();

  // Model was last seen by THIS browser 8 days ago, but went down only 10 minutes ago upstream -> MUST NOT prune
  const staleBrowserSaved = [
    { name: 'Gemma4', visible: true, deprecated: false, lastOnlineAt: eightDaysAgo, addedAt: 0 },
    { name: 'RecentlyDown', visible: true, deprecated: false, lastOnlineAt: eightDaysAgo, addedAt: 0 },
    { name: 'LegacyDownNoLastSeen', visible: true, deprecated: false, lastOnlineAt: 0, addedAt: 0 },
    { name: 'LegacyVanished', visible: true, deprecated: false, lastOnlineAt: 0, addedAt: 0 }
  ];
  const status9 = {
    models: [{ name: 'Gemma4' }],
    down_models: [
      { name: 'RecentlyDown', status: 'down', last_seen: tenMinAgoIso },
      { name: 'LegacyDownNoLastSeen', status: 'down', last_seen: '' }
    ],
    archived_models: []
  };

  const res9 = LiveNodes.reconcileConfig(staleBrowserSaved, status9, BASE_NOW);
  assert.deepStrictEqual(
    res9.config.map(n => n.name),
    ['Gemma4', 'RecentlyDown', 'LegacyDownNoLastSeen'],
    'RecentlyDown (10m ago) and LegacyDownNoLastSeen (explicitly down, clock starts nowMs) survive; LegacyVanished is pruned'
  );
  assert.strictEqual(res9.config.find(n => n.name === 'RecentlyDown').lastOnlineAt, Date.parse(tenMinAgoIso));
  assert.strictEqual(res9.config.find(n => n.name === 'LegacyDownNoLastSeen').lastOnlineAt, BASE_NOW);
  assert.deepStrictEqual(res9.stats.pruned, ['LegacyVanished']);

  // deprecated_offline can be undeprecated via restoreNode and stays offline until back online
  let depOffline = LiveNodes.deprecateNode(res9.config, 'RecentlyDown');
  const viewDepOffline = LiveNodes.partitionForModal(depOffline, status9, '', BASE_NOW);
  assert.strictEqual(viewDepOffline.archived[0].statusKind, 'deprecated_offline');
  assert.strictEqual(viewDepOffline.archived[0].deprecated, true);

  depOffline = LiveNodes.restoreNode(depOffline, 'RecentlyDown');
  assert.strictEqual(depOffline[0].deprecated, false);
  assert.strictEqual(depOffline[0].visible, true);

  // Corrupt array in localStorage cleans up with changed: true even on empty/outage payload
  const corruptRes = LiveNodes.reconcileConfig([null, { name: '' }], null, BASE_NOW);
  assert.strictEqual(corruptRes.changed, true);
  assert.deepStrictEqual(corruptRes.config, []);
}
console.log('PASS: Math.max down last_seen, legacy down grace, deprecated_offline restore.\n');

console.log('==============================================');
