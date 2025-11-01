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
    typeof target[namespace] === 'object' && target[namespace] !== null ? target[namespace] : {};

  const api = { ...existing, resolveGlobalTarget, getGlobalTarget };

  function loadSharedGlobals(candidateRoot) {
    const rootCandidate = typeof candidateRoot === 'object' && candidateRoot ? candidateRoot : null;
    const fromRoot =
      rootCandidate &&
      typeof rootCandidate.StreamWeaverSharedGlobals === 'object' &&
      rootCandidate.StreamWeaverSharedGlobals
        ? rootCandidate.StreamWeaverSharedGlobals
        : null;

    const shared =
      fromRoot ||
      (typeof api === 'object' && api && typeof api.getGlobalTarget === 'function' ? api : null) ||
      (typeof require === 'function'
        ? (() => {
            try {
              return require('./sharedGlobals');
            } catch (error) {
              return null;
            }
          })()
        : null);

    if (!shared || typeof shared.getGlobalTarget !== 'function') {
      throw new Error('StreamWeaverSharedGlobals.getGlobalTarget is not available');
    }

    return shared;
  }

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

  Object.defineProperty(api, 'loadSharedGlobals', {
    value: loadSharedGlobals,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  target[namespace] = api;

  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
