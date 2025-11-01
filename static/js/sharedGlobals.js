(function initializeSharedGlobals(root) {
  function resolveGlobalTarget(candidate) {
    if (typeof candidate === 'object' && candidate) {
      return candidate;
    }
    if (typeof globalThis === 'object' && globalThis) {
      return globalThis;
    }
    if (typeof window === 'object' && window) {
      return window;
    }
    return {};
  }

  function getGlobalTarget(candidate) {
    return resolveGlobalTarget(candidate);
  }

  const target = resolveGlobalTarget(root);
  const namespace = 'StreamWeaverSharedGlobals';

  const existing =
    typeof target[namespace] === 'object' && target[namespace] !== null
      ? target[namespace]
      : {};

  const api = { ...existing, resolveGlobalTarget, getGlobalTarget };

  Object.defineProperty(api, 'resolveGlobalTarget', {
    value: resolveGlobalTarget,
    enumerable: true,
    configurable: true,
    writable: false,
  });
  Object.defineProperty(api, 'getGlobalTarget', {
    value: getGlobalTarget,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  target[namespace] = api;

  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
