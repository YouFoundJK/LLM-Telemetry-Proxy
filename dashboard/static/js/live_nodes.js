/**
 * Telemetry Dashboard Live Model Nodes Lifecycle Module
 * Pure, DOM-free state management for auto-pruning retired upstream models,
 * manual deprecation, top-insertion of newly launched models, and reordering.
 */

const TelemetryLiveNodes = (() => {
  const OFFLINE_GRACE_MS = 7 * 24 * 60 * 60 * 1000;
  const NEW_BADGE_TTL_MS = 24 * 60 * 60 * 1000;
  const LAST_ONLINE_SYNC_INTERVAL_MS = 60 * 60 * 1000;

  function _normKey(name) {
    return typeof name === 'string' ? name.trim().toLowerCase() : '';
  }

  function _toNonNegativeNum(val) {
    const n = Number(val);
    return Number.isFinite(n) && n > 0 ? n : 0;
  }

  function _normalizeEntry(entry) {
    if (!entry || typeof entry !== 'object') return null;
    const name = typeof entry.name === 'string' ? entry.name.trim() : '';
    if (!name) return null;
    const deprecated = Boolean(entry.deprecated);
    return {
      name,
      visible: deprecated ? false : Boolean(entry.visible),
      deprecated,
      lastOnlineAt: _toNonNegativeNum(entry.lastOnlineAt),
      addedAt: _toNonNegativeNum(entry.addedAt)
    };
  }

  /**
   * Normalizes saved config array, migrating legacy `{ name, visible }` entries,
   * dropping invalid entries, deduplicating case-insensitively, and enforcing invariants.
   */
  function normalizeSavedConfig(rawConfig) {
    if (!Array.isArray(rawConfig)) return [];
    const seen = new Set();
    const out = [];
    for (let i = 0; i < rawConfig.length; i++) {
      const norm = _normalizeEntry(rawConfig[i]);
      if (!norm) continue;
      const key = _normKey(norm.name);
      if (seen.has(key)) continue;
      seen.add(key);
      out.push(norm);
    }
    return out;
  }

  function _buildOnlineSet(onlineNames) {
    if (!Array.isArray(onlineNames)) return null;
    const set = new Set();
    for (let i = 0; i < onlineNames.length; i++) {
      const item = onlineNames[i];
      const name = typeof item === 'string' ? item : (item && item.name);
      const key = _normKey(name);
      if (key) set.add(key);
    }
    return set;
  }

  function _isOnlineName(name, onlineSet) {
    if (!onlineSet) return true;
    return onlineSet.has(_normKey(name));
  }

  function _isActiveEntry(node, onlineSet) {
    return Boolean(node && !node.deprecated && _isOnlineName(node.name, onlineSet));
  }

  function _configsEqual(a, b) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      const x = a[i];
      const y = b[i];
      if (!x || !y) return false;
      if (
        x.name !== y.name ||
        x.visible !== y.visible ||
        x.deprecated !== y.deprecated ||
        x.lastOnlineAt !== y.lastOnlineAt ||
        x.addedAt !== y.addedAt
      ) {
        return false;
      }
    }
    return true;
  }

  function hasLiveSnapshot(serverStatusData) {
    if (!serverStatusData || typeof serverStatusData !== 'object' || !Array.isArray(serverStatusData.models)) {
      return false;
    }
    const downCount = Array.isArray(serverStatusData.down_models) ? serverStatusData.down_models.length : 0;
    const archivedCount = Array.isArray(serverStatusData.archived_models) ? serverStatusData.archived_models.length : 0;
    return (serverStatusData.models.length + downCount + archivedCount) > 0;
  }

  /**
   * Reconciles saved node config against `/api/server-status` payload:
   * - Updates `lastOnlineAt` and canonical casing for online models.
   * - Auto-prunes `archived_models` immediately.
   * - Keeps `down_models` or absent models within `OFFLINE_GRACE_MS`, otherwise prunes.
   * - Prepends newly discovered online models to the top (or appends on initial bootstrap).
   */
  function reconcileConfig(savedConfig, serverStatusData, nowMs = Date.now()) {
    const normalized = normalizeSavedConfig(savedConfig);
    const rawMatchedNormalized = Array.isArray(savedConfig) && _configsEqual(savedConfig, normalized);

    if (!serverStatusData || typeof serverStatusData !== 'object') {
      return {
        config: normalized,
        changed: Array.isArray(savedConfig) && !rawMatchedNormalized,
        stats: { added: [], pruned: [] }
      };
    }

    const onlineList = Array.isArray(serverStatusData.models) ? serverStatusData.models : [];
    const downList = Array.isArray(serverStatusData.down_models) ? serverStatusData.down_models : [];
    const archivedList = Array.isArray(serverStatusData.archived_models) ? serverStatusData.archived_models : [];

    if ((onlineList.length + downList.length + archivedList.length) === 0) {
      return {
        config: normalized,
        changed: Array.isArray(savedConfig) && !rawMatchedNormalized,
        stats: { added: [], pruned: [] }
      };
    }

    const onlineMap = new Map();
    for (let i = 0; i < onlineList.length; i++) {
      const m = onlineList[i];
      const name = typeof m === 'string' ? m.trim() : (m && typeof m.name === 'string' ? m.name.trim() : '');
      const key = _normKey(name);
      if (key && !onlineMap.has(key)) {
        onlineMap.set(key, name);
      }
    }

    const downMap = new Map();
    for (let i = 0; i < downList.length; i++) {
      const d = downList[i];
      const name = typeof d === 'string' ? d.trim() : (d && typeof d.name === 'string' ? d.name.trim() : '');
      const key = _normKey(name);
      if (key && !downMap.has(key)) {
        const parsedMs = d && typeof d === 'object' && d.last_seen ? Date.parse(d.last_seen) : NaN;
        downMap.set(key, {
          name,
          lastSeenMs: Number.isFinite(parsedMs) && parsedMs > 0 ? parsedMs : 0
        });
      }
    }

    const archivedSet = new Set();
    for (let i = 0; i < archivedList.length; i++) {
      const a = archivedList[i];
      const name = typeof a === 'string' ? a : (a && a.name);
      const key = _normKey(name);
      if (key) archivedSet.add(key);
    }

    const wasEmpty = normalized.length === 0;
    const keptEntries = [];
    const existingKeys = new Set();
    const pruned = [];

    for (let i = 0; i < normalized.length; i++) {
      const node = normalized[i];
      const key = _normKey(node.name);
      existingKeys.add(key);

      if (onlineMap.has(key)) {
        const canonicalName = onlineMap.get(key);
        const shouldRefreshLastOnline = !(node.lastOnlineAt > 0 && nowMs >= node.lastOnlineAt && (nowMs - node.lastOnlineAt) < LAST_ONLINE_SYNC_INTERVAL_MS);
        keptEntries.push({
          name: canonicalName,
          visible: node.deprecated ? false : Boolean(node.visible),
          deprecated: node.deprecated,
          lastOnlineAt: shouldRefreshLastOnline ? nowMs : node.lastOnlineAt,
          addedAt: node.addedAt
        });
      } else if (archivedSet.has(key)) {
        pruned.push(node.name);
      } else if (downMap.has(key)) {
        const downInfo = downMap.get(key);
        const effectiveLastOnline = Math.max(node.lastOnlineAt, downInfo.lastSeenMs) || nowMs;
        if ((nowMs - effectiveLastOnline) <= OFFLINE_GRACE_MS) {
          keptEntries.push({
            name: downInfo.name || node.name,
            visible: node.deprecated ? false : Boolean(node.visible),
            deprecated: node.deprecated,
            lastOnlineAt: effectiveLastOnline,
            addedAt: node.addedAt
          });
        } else {
          pruned.push(node.name);
        }
      } else {
        if (node.lastOnlineAt > 0 && (nowMs - node.lastOnlineAt) <= OFFLINE_GRACE_MS) {
          keptEntries.push({ ...node });
        } else {
          pruned.push(node.name);
        }
      }
    }

    const newEntries = [];
    const added = [];
    for (const [key, canonicalName] of onlineMap.entries()) {
      if (!existingKeys.has(key)) {
        added.push(canonicalName);
        newEntries.push({
          name: canonicalName,
          visible: true,
          deprecated: false,
          lastOnlineAt: nowMs,
          addedAt: wasEmpty ? 0 : nowMs
        });
      }
    }

    const finalConfig = [...newEntries, ...keptEntries];

    const changed = !rawMatchedNormalized || !_configsEqual(normalized, finalConfig);

    return {
      config: finalConfig,
      changed,
      stats: { added, pruned }
    };
  }

  /**
   * Partitions config into `active` and `archived` lists for the modal UI,
   * applying search filtering and computing counts and boundary flags.
   */
  function partitionForModal(config, serverStatusData, searchQuery = '', nowMs = Date.now()) {
    const normalized = normalizeSavedConfig(config);
    const liveSnapshotAvailable = hasLiveSnapshot(serverStatusData);

    const onlineSet = liveSnapshotAvailable ? _buildOnlineSet(serverStatusData.models) : null;
    const allActive = [];
    const allArchived = [];

    let visibleActive = 0;
    let uncheckedActive = 0;
    let offlineArchived = 0;
    let deprecatedOnline = 0;

    for (let i = 0; i < normalized.length; i++) {
      const node = normalized[i];
      const isOnline = _isOnlineName(node.name, onlineSet);
      if (!node.deprecated && isOnline) {
        if (node.visible) visibleActive++;
        else uncheckedActive++;
        allActive.push({
          ...node,
          isOnline: true,
          isNew: Boolean(node.addedAt > 0 && (nowMs - node.addedAt) <= NEW_BADGE_TTL_MS),
          activeIndex: allActive.length,
          isFirstActive: false,
          isLastActive: false
        });
      } else {
        const statusKind = (!isOnline && node.deprecated)
          ? 'deprecated_offline'
          : (!isOnline ? 'offline' : 'deprecated');
        if (!isOnline) offlineArchived++;
        else deprecatedOnline++;
        allArchived.push({
          ...node,
          isOnline,
          statusKind
        });
      }
    }

    for (let i = 0; i < allActive.length; i++) {
      allActive[i].isFirstActive = i === 0;
      allActive[i].isLastActive = i === allActive.length - 1;
    }

    const q = (searchQuery || '').trim().toLowerCase();
    const active = q
      ? allActive.filter(item => item.name.toLowerCase().includes(q))
      : allActive;
    const archived = q
      ? allArchived.filter(item => item.name.toLowerCase().includes(q))
      : allArchived;

    return {
      active,
      archived,
      counts: {
        totalActive: allActive.length,
        visibleActive,
        uncheckedActive,
        totalArchived: allArchived.length,
        offlineArchived,
        deprecatedOnline
      }
    };
  }

  function setNodeVisibility(config, name, visible) {
    const targetKey = _normKey(name);
    const list = normalizeSavedConfig(config);
    if (!targetKey) return list;
    const nextVisible = Boolean(visible);
    return list.map(n => {
      if (_normKey(n.name) !== targetKey) return n;
      return {
        ...n,
        visible: nextVisible,
        deprecated: nextVisible ? false : n.deprecated,
        addedAt: 0
      };
    });
  }

  function setAllActiveVisibility(config, onlineNames, visible) {
    const onlineSet = _buildOnlineSet(onlineNames);
    const nextVisible = Boolean(visible);
    return normalizeSavedConfig(config).map(n => {
      if (!_isActiveEntry(n, onlineSet)) return n;
      return {
        ...n,
        visible: nextVisible,
        addedAt: 0
      };
    });
  }

  function deprecateNode(config, name) {
    const targetKey = _normKey(name);
    const list = normalizeSavedConfig(config);
    if (!targetKey) return list;
    return list.map(n => {
      if (_normKey(n.name) !== targetKey) return n;
      return {
        ...n,
        deprecated: true,
        visible: false,
        addedAt: 0
      };
    });
  }

  function deprecateUnchecked(config, onlineNames) {
    const onlineSet = _buildOnlineSet(onlineNames);
    let count = 0;
    const next = normalizeSavedConfig(config).map(n => {
      if (_isActiveEntry(n, onlineSet) && !n.visible) {
        count++;
        return {
          ...n,
          deprecated: true,
          visible: false,
          addedAt: 0
        };
      }
      return n;
    });
    return { config: next, count };
  }

  function restoreNode(config, name) {
    const targetKey = _normKey(name);
    const list = normalizeSavedConfig(config);
    if (!targetKey) return list;
    const idx = list.findIndex(n => _normKey(n.name) === targetKey);
    if (idx === -1) return list;
    const restored = {
      ...list[idx],
      deprecated: false,
      visible: true,
      addedAt: 0
    };
    list.splice(idx, 1);
    list.unshift(restored);
    return list;
  }

  function removeNode(config, name) {
    const targetKey = _normKey(name);
    const list = normalizeSavedConfig(config);
    if (!targetKey) return list;
    return list.filter(n => _normKey(n.name) !== targetKey);
  }

  function purgeOfflineNodes(config, onlineNames) {
    const onlineSet = _buildOnlineSet(onlineNames);
    const list = normalizeSavedConfig(config);
    if (!onlineSet) return { config: list, count: 0 };
    let count = 0;
    const next = list.filter(n => {
      if (_isOnlineName(n.name, onlineSet)) return true;
      count++;
      return false;
    });
    return { config: next, count };
  }

  function moveActiveNode(config, name, direction, onlineNames) {
    const targetKey = _normKey(name);
    const list = normalizeSavedConfig(config);
    if (!targetKey) return list;
    const onlineSet = _buildOnlineSet(onlineNames);

    const activeIndices = [];
    for (let i = 0; i < list.length; i++) {
      if (_isActiveEntry(list[i], onlineSet)) {
        activeIndices.push(i);
      }
    }

    const posInActive = activeIndices.findIndex(i => _normKey(list[i].name) === targetKey);
    if (posInActive === -1) return list;

    const currentIdx = activeIndices[posInActive];
    const targetItem = { ...list[currentIdx], addedAt: 0 };

    if (direction === 'top') {
      if (currentIdx === 0 && activeIndices[0] === 0) {
        list[0] = targetItem;
        return list;
      }
      list.splice(currentIdx, 1);
      list.unshift(targetItem);
      return list;
    }

    if (direction === 'up') {
      if (posInActive <= 0) return list;
      const prevActiveIdx = activeIndices[posInActive - 1];
      list.splice(currentIdx, 1);
      list.splice(prevActiveIdx, 0, targetItem);
      return list;
    }

    if (direction === 'down') {
      if (posInActive >= activeIndices.length - 1) return list;
      const nextActiveIdx = activeIndices[posInActive + 1];
      list.splice(currentIdx, 1);
      // After removing currentIdx (which is < nextActiveIdx), nextActiveIdx shifted left by 1,
      // so inserting immediately after it is at index `nextActiveIdx`.
      list.splice(nextActiveIdx, 0, targetItem);
      return list;
    }

    return list;
  }

  function reorderActiveNode(config, draggedName, targetName, placeAfter) {
    const draggedKey = _normKey(draggedName);
    const targetKey = _normKey(targetName);
    const list = normalizeSavedConfig(config);
    if (!draggedKey || !targetKey || draggedKey === targetKey) return list;

    const draggedIdx = list.findIndex(n => _normKey(n.name) === draggedKey);
    if (draggedIdx === -1) return list;

    const draggedItem = { ...list[draggedIdx], addedAt: 0 };
    list.splice(draggedIdx, 1);

    const targetIdx = list.findIndex(n => _normKey(n.name) === targetKey);
    if (targetIdx === -1) {
      list.splice(draggedIdx, 0, draggedItem);
      return list;
    }

    const insertIdx = placeAfter ? targetIdx + 1 : targetIdx;
    list.splice(insertIdx, 0, draggedItem);
    return list;
  }

  /**
   * Filters and sorts online server models according to saved config for UI.renderServerStatus.
   */
  function getVisibleOnlineModels(serverModels, config) {
    const allModels = Array.isArray(serverModels) ? serverModels : [];
    const normalized = normalizeSavedConfig(config);
    if (normalized.length === 0) {
      return allModels;
    }

    const configMap = new Map();
    for (let i = 0; i < normalized.length; i++) {
      const n = normalized[i];
      configMap.set(_normKey(n.name), {
        visible: Boolean(n.visible) && !n.deprecated,
        index: i
      });
    }

    const visibleModels = allModels.filter(m => {
      const conf = configMap.get(_normKey(m && m.name));
      return conf ? conf.visible : false;
    });

    visibleModels.sort((a, b) => {
      const confA = configMap.get(_normKey(a && a.name));
      const confB = configMap.get(_normKey(b && b.name));
      const idxA = confA ? confA.index : Number.MAX_SAFE_INTEGER;
      const idxB = confB ? confB.index : Number.MAX_SAFE_INTEGER;
      return idxA - idxB;
    });

    return visibleModels;
  }

  const moduleExports = {
    OFFLINE_GRACE_MS,
    NEW_BADGE_TTL_MS,
    LAST_ONLINE_SYNC_INTERVAL_MS,
    hasLiveSnapshot,
    normalizeSavedConfig,
    reconcileConfig,
    partitionForModal,
    setNodeVisibility,
    setAllActiveVisibility,
    deprecateNode,
    deprecateUnchecked,
    restoreNode,
    removeNode,
    purgeOfflineNodes,
    moveActiveNode,
    reorderActiveNode,
    getVisibleOnlineModels
  };

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = moduleExports;
  }

  return moduleExports;
})();
