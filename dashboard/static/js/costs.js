/**
 * Telemetry Dashboard Cost Calculation Module
 * Normalizes multi-tier model pricing intervals and enriches call/rollup records with USD costs.
 */

const TelemetryCosts = (() => {
  /**
   * Normalizes model costs config into a lookup structure with pre-sorted, epoch-parsed tiers.
   */
  function normalizeModelCostsConfig(rawCosts) {
    if (!rawCosts || typeof rawCosts !== 'object') return {};
    const normalized = {};
    for (const [k, val] of Object.entries(rawCosts)) {
      if (Array.isArray(val)) {
        const tiers = val.map(entry => {
          const dateStr = entry.effective_date || entry.last_updated || '1970-01-01';
          const fullIso = dateStr.includes('T') ? dateStr : `${dateStr}T00:00:00Z`;
          let epoch = new Date(fullIso).getTime();
          if (isNaN(epoch)) epoch = 0;
          return {
            epoch,
            effective_date: dateStr,
            input_cost_per_million: Number(entry.input_cost_per_million) || 0,
            output_cost_per_million: Number(entry.output_cost_per_million) || 0,
            provider_source: entry.provider_source || 'Unknown',
            last_updated: entry.last_updated || dateStr
          };
        }).sort((a, b) => a.epoch - b.epoch);
        normalized[k] = tiers;
      } else if (val && typeof val === 'object') {
        const dateStr = val.effective_date || val.last_updated || '1970-01-01';
        const fullIso = dateStr.includes('T') ? dateStr : `${dateStr}T00:00:00Z`;
        let epoch = new Date(fullIso).getTime();
        if (isNaN(epoch)) epoch = 0;
        normalized[k] = [{
          epoch,
          effective_date: dateStr,
          input_cost_per_million: Number(val.input_cost_per_million) || 0,
          output_cost_per_million: Number(val.output_cost_per_million) || 0,
          provider_source: val.provider_source || 'Unknown',
          last_updated: val.last_updated || dateStr
        }];
      }
    }
    return normalized;
  }

  /**
   * Resolves the active model cost tier for a given model and call timestamp based on intervals.
   */
  function getModelCostForCall(normalizedCosts, rawModel, callTimestamp) {
    if (!normalizedCosts || !rawModel) return null;
    const modelKey = String(rawModel).trim().toLowerCase();
    const costKeys = Object.keys(normalizedCosts);
    if (!costKeys.length) return null;

    let matchedKey = null;
    for (const k of costKeys) {
      if (modelKey === k.toLowerCase()) {
        matchedKey = k;
        break;
      }
    }
    if (!matchedKey) {
      const sortedKeys = [...costKeys].sort((a, b) => b.length - a.length);
      for (const k of sortedKeys) {
        if (modelKey.includes(k.toLowerCase())) {
          matchedKey = k;
          break;
        }
      }
    }
    if (!matchedKey) {
      for (const k of costKeys) {
        if (k.toLowerCase().includes(modelKey)) {
          matchedKey = k;
          break;
        }
      }
    }

    if (!matchedKey) return null;
    const tiers = normalizedCosts[matchedKey];
    if (!tiers || !tiers.length) return null;

    let callEpoch = NaN;
    if (callTimestamp) {
      callEpoch = new Date(callTimestamp).getTime();
    }

    if (isNaN(callEpoch)) {
      return tiers[tiers.length - 1];
    }
    if (callEpoch < tiers[0].epoch) {
      return tiers[0];
    }
    for (let i = tiers.length - 1; i >= 0; i--) {
      if (callEpoch >= tiers[i].epoch) {
        return tiers[i];
      }
    }
    return tiers[0];
  }

  /**
   * Enriches raw or compacted call records with USD cost fields.
   * Note: input_tokens and output_tokens are already row totals (even on rolled-up rows).
   */
  function enrichCallsWithCosts(calls, modelCosts, normalizedCostsCache = null) {
    if (!calls || !modelCosts) return normalizedCostsCache;
    const normalized = normalizedCostsCache || normalizeModelCostsConfig(modelCosts);

    calls.forEach(c => {
      const costConfig = getModelCostForCall(normalized, c.model, c.timestamp);
      if (costConfig) {
        c.input_cost = ((c.input_tokens || 0) / 1e6) * (costConfig.input_cost_per_million || 0);
        c.output_cost = ((c.output_tokens || 0) / 1e6) * (costConfig.output_cost_per_million || 0);
        c.total_cost = c.input_cost + c.output_cost;
        c.provider_source = costConfig.provider_source || 'Unknown';
        c.last_updated = costConfig.effective_date || costConfig.last_updated || '';
        c.effective_date = costConfig.effective_date || costConfig.last_updated || '';
      } else {
        c.input_cost = 0;
        c.output_cost = 0;
        c.total_cost = 0;
        c.provider_source = 'Unknown';
        c.last_updated = '';
        c.effective_date = '';
      }
    });

    return normalized;
  }

  const moduleExports = {
    normalizeModelCostsConfig,
    getModelCostForCall,
    enrichCallsWithCosts
  };

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = moduleExports;
  }

  return moduleExports;
})();
