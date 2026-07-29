const { withLock, readStore } = require('./db');

const VALID_CONFIG_KEYS = [
  'max-retries',
  'backoff-base',
  'target_workers',
  'autoscale'
];

/**
 * Gets a configuration value by key.
 * @param {string} key 
 * @param {string} [overridePath]
 * @returns {string|null}
 */
function getConfig(key, overridePath) {
  const store = readStore(overridePath);
  return store.config && store.config[key] !== undefined ? store.config[key] : null;
}

/**
 * Sets a configuration key to a given value under cross-process lock.
 * @param {string} key 
 * @param {string|number} value 
 * @param {string} [overridePath]
 * @returns {void}
 */
function setConfig(key, value, overridePath) {
  if (!VALID_CONFIG_KEYS.includes(key)) {
    throw new Error(`Invalid configuration key '${key}'. Allowed keys: ${VALID_CONFIG_KEYS.join(', ')}`);
  }

  const strVal = String(value).toLowerCase().trim();

  if (key === 'autoscale') {
    if (strVal !== 'true' && strVal !== 'false' && strVal !== '1' && strVal !== '0') {
      throw new Error(`Configuration value for '${key}' must be 'true' or 'false'.`);
    }
    const normVal = (strVal === 'true' || strVal === '1') ? 'true' : 'false';
    withLock((store, save) => {
      store.config = store.config || {};
      store.config[key] = normVal;
      save(store);
    }, overridePath);
    return;
  }

  const numVal = parseInt(value, 10);
  if (isNaN(numVal) || numVal < 0) {
    throw new Error(`Configuration value for '${key}' must be a non-negative integer.`);
  }

  withLock((store, save) => {
    if (!store.config) {
      store.config = {};
    }
    store.config[key] = numVal.toString();
    save(store);
  }, overridePath);
}

/**
 * Returns all configuration key-value pairs.
 * @param {string} [overridePath]
 * @returns {Record<string, string>}
 */
function getAllConfig(overridePath) {
  const store = readStore(overridePath);
  return store.config || {};
}

/**
 * Returns formatted configuration and constants table for queuectl config show.
 * @param {string} [overridePath]
 * @returns {Array<object>}
 */
function getDetailedConfigTable(overridePath) {
  const store = readStore(overridePath);
  const cfg = store.config || {};
  return [
    { Setting: 'max-retries', Value: cfg['max-retries'] || '3', Description: 'Maximum retry attempts for failed jobs' },
    { Setting: 'backoff-base', Value: cfg['backoff-base'] || '2', Description: 'Exponential backoff base multiplier in seconds' },
    { Setting: 'target_workers', Value: cfg['target_workers'] || '1', Description: 'Target count of concurrent active workers' },
    { Setting: 'autoscale', Value: cfg['autoscale'] || 'false', Description: 'Dynamic queue-depth worker auto-scaling flag' },
    { Setting: 'heartbeat interval', Value: '3s (3000ms)', Description: 'Worker heartbeat tick interval while processing' },
    { Setting: 'zombie timeout', Value: '8s (8000ms)', Description: 'Heartbeat staleness threshold for Zombie status' },
    { Setting: 'dead timeout', Value: '15s (15000ms)', Description: 'Heartbeat staleness threshold for Dead worker recovery' }
  ];
}

module.exports = {
  getConfig,
  setConfig,
  getAllConfig,
  getDetailedConfigTable,
  VALID_CONFIG_KEYS,
};
