(function registerModuleAccess(root) {
  function resolveSharedGlobalsLoader(rootScope) {
    if (
      typeof rootScope === 'object' &&
      rootScope &&
      typeof rootScope.StreamWeaverSharedGlobals === 'object' &&
      rootScope.StreamWeaverSharedGlobals &&
      typeof rootScope.StreamWeaverSharedGlobals.loadSharedGlobals === 'function'
    ) {
      return rootScope.StreamWeaverSharedGlobals.loadSharedGlobals;
    }

    if (typeof require === 'function') {
      try {
        const module = require('./sharedGlobals');
        if (module && typeof module.loadSharedGlobals === 'function') {
          return module.loadSharedGlobals;
        }
      } catch (error) {
        // ignore module resolution errors and fall through to returning null
      }
    }

    return null;
  }

  function loadSharedGlobals(rootScope) {
    const loader = resolveSharedGlobalsLoader(rootScope);
    if (typeof loader !== 'function') {
      throw new Error('StreamWeaverSharedGlobals.loadSharedGlobals is not available');
    }
    return loader(rootScope);
  }

  function resolveModule(rootScope, options = {}) {
    const {
      namespace = null,
      requirePath = null,
      validate = null,
      errorMessage = 'Required module is not available',
      sharedGlobals: providedSharedGlobals = null,
    } = options;

    const sharedGlobals =
      providedSharedGlobals && typeof providedSharedGlobals.getGlobalTarget === 'function'
        ? providedSharedGlobals
        : loadSharedGlobals(rootScope);

    const target = sharedGlobals.getGlobalTarget(rootScope);

    let candidate =
      namespace && target && typeof target === 'object'
        ? target[namespace]
        : undefined;

    if (!candidate && typeof require === 'function' && requirePath) {
      try {
        candidate = require(requirePath);
      } catch (error) {
        // ignore module resolution errors so validation can handle missing modules
      }
    }

    const validator =
      typeof validate === 'function' ? validate : (value) => value !== undefined && value !== null;

    if (!validator(candidate)) {
      throw new Error(errorMessage);
    }

    return candidate;
  }

  function resolveOptionalModule(rootScope, options = {}) {
    try {
      return resolveModule(rootScope, options);
    } catch (error) {
      return options && Object.prototype.hasOwnProperty.call(options, 'fallback')
        ? options.fallback
        : null;
    }
  }

  const api = {
    resolveSharedGlobalsLoader,
    loadSharedGlobals,
    resolveModule,
    resolveOptionalModule,
  };

  Object.defineProperty(api, 'resolveSharedGlobalsLoader', {
    value: resolveSharedGlobalsLoader,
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
  Object.defineProperty(api, 'resolveModule', {
    value: resolveModule,
    enumerable: true,
    configurable: true,
    writable: false,
  });
  Object.defineProperty(api, 'resolveOptionalModule', {
    value: resolveOptionalModule,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  const namespace = 'StreamWeaverModuleAccess';
  const target =
    typeof root === 'object' && root
      ? root
      : typeof globalThis === 'object' && globalThis
        ? globalThis
        : typeof window === 'object' && window
          ? window
          : {};

  target[namespace] = api;

  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
