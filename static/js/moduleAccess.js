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

  function resolveModuleAccess(rootScope) {
    const existing =
      typeof rootScope === 'object' &&
      rootScope &&
      typeof rootScope.StreamWeaverModuleAccess === 'object'
        ? rootScope.StreamWeaverModuleAccess
        : null;

    if (existing && typeof existing.loadSharedGlobals === 'function') {
      return existing;
    }

    if (typeof require === 'function') {
      try {
        const module = require('./moduleAccess');
        if (module && typeof module.loadSharedGlobals === 'function') {
          return module;
        }
      } catch (error) {
        // ignore module resolution errors and fall through to throwing below
      }
    }

    throw new Error('StreamWeaverModuleAccess.resolveModuleAccess is not available');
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
      namespace && target && typeof target === 'object' ? target[namespace] : undefined;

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

  function ensureModuleAccess(rootScope) {
    const target =
      typeof rootScope === 'object' && rootScope
        ? rootScope
        : typeof globalThis === 'object' && globalThis
          ? globalThis
          : typeof window === 'object' && window
            ? window
            : {};

    const namespace =
      typeof target.StreamWeaverModuleAccess === 'object' && target.StreamWeaverModuleAccess
        ? target.StreamWeaverModuleAccess
        : null;

    if (
      namespace &&
      typeof namespace.ensureModuleAccess === 'function' &&
      namespace.ensureModuleAccess !== ensureModuleAccess
    ) {
      return namespace.ensureModuleAccess(rootScope);
    }

    if (namespace && typeof namespace.resolveModuleAccess === 'function') {
      return namespace.resolveModuleAccess(rootScope);
    }

    if (namespace && typeof namespace.loadSharedGlobals === 'function') {
      return namespace;
    }

    if (typeof require === 'function') {
      try {
        const module = require('./moduleAccess');
        if (
          module &&
          typeof module.ensureModuleAccess === 'function' &&
          module.ensureModuleAccess !== ensureModuleAccess
        ) {
          return module.ensureModuleAccess(rootScope);
        }
        if (module && typeof module.resolveModuleAccess === 'function') {
          return module.resolveModuleAccess(rootScope);
        }
        if (module && typeof module.loadSharedGlobals === 'function') {
          return module;
        }
      } catch (error) {
        // ignore module resolution errors and fall through to throwing below
      }
    }

    throw new Error('StreamWeaverModuleAccess.ensureModuleAccess is not available');
  }

  function getModuleAccess(rootScope) {
    const namespace =
      typeof rootScope === 'object' &&
      rootScope &&
      typeof rootScope.StreamWeaverModuleAccess === 'object'
        ? rootScope.StreamWeaverModuleAccess
        : null;

    if (
      namespace &&
      typeof namespace.getModuleAccess === 'function' &&
      namespace.getModuleAccess !== getModuleAccess
    ) {
      return namespace.getModuleAccess(rootScope);
    }

    if (namespace && typeof namespace.loadSharedGlobals === 'function') {
      return namespace;
    }

    return ensureModuleAccess(rootScope);
  }

  const api = {
    ensureModuleAccess,
    resolveModuleAccess,
    resolveSharedGlobalsLoader,
    loadSharedGlobals,
    resolveModule,
    resolveOptionalModule,
    getModuleAccess,
  };

  Object.defineProperty(api, 'resolveModuleAccess', {
    value: resolveModuleAccess,
    enumerable: true,
    configurable: true,
    writable: false,
  });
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
  Object.defineProperty(api, 'ensureModuleAccess', {
    value: ensureModuleAccess,
    enumerable: true,
    configurable: true,
    writable: false,
  });
  Object.defineProperty(api, 'getModuleAccess', {
    value: getModuleAccess,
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
