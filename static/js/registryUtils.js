(function registerRegistryUtilsModule(root) {
  const moduleAccess = (function resolveModuleAccess(rootScope) {
    const namespace =
      typeof rootScope.StreamWeaverModuleAccess === 'object' &&
      rootScope.StreamWeaverModuleAccess
        ? rootScope.StreamWeaverModuleAccess
        : null;

    if (namespace && typeof namespace.resolveModuleAccess === 'function') {
      return namespace.resolveModuleAccess(rootScope);
    }

    if (typeof require === 'function') {
      try {
        const module = require('./moduleAccess');
        if (module && typeof module.resolveModuleAccess === 'function') {
          return module.resolveModuleAccess(rootScope);
        }
        if (!namespace && module && typeof module.loadSharedGlobals === 'function') {
          return module;
        }
      } catch (error) {
        // ignore module resolution errors and fall through to legacy handling below
      }
    }

    if (namespace && typeof namespace.loadSharedGlobals === 'function') {
      return namespace;
    }

    throw new Error('StreamWeaverModuleAccess.resolveModuleAccess is not available');
  })(root);

  const sharedGlobals = moduleAccess.loadSharedGlobals(root);

  const numericNormalizers = moduleAccess.resolveModule(root, {
    namespace: 'StreamWeaverNumericNormalizers',
    requirePath: './numericNormalizers',
    validate: (candidate) =>
      candidate && typeof candidate.createNumericNormalizer === 'function',
    errorMessage:
      'StreamWeaverNumericNormalizers.createNumericNormalizer is not available',
    sharedGlobals,
  });

  const { createNumericNormalizer } = numericNormalizers;

  const target = sharedGlobals.getGlobalTarget(root);
  const namespace = 'StreamWeaverRegistryUtils';

  const normalizeSchemaIdValue = createNumericNormalizer([
    'schema_id',
    'schemaId',
    'id',
  ]);

  const normalizeSubjectId = createNumericNormalizer([
    'subject_id',
    'subjectId',
  ]);

  const normalizeTopicIdValue = createNumericNormalizer([
    'topic_id',
    'topicId',
    'id',
  ]);

  const existing =
    typeof target[namespace] === 'object' && target[namespace] !== null ? target[namespace] : {};

  const api = {
    ...existing,
    createNumericNormalizer,
    normalizeSchemaIdValue,
    normalizeSubjectId,
    normalizeTopicIdValue,
  };

  Object.defineProperty(api, 'createNumericNormalizer', {
    value: createNumericNormalizer,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  Object.defineProperty(api, 'normalizeSchemaIdValue', {
    value: normalizeSchemaIdValue,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  Object.defineProperty(api, 'normalizeSubjectId', {
    value: normalizeSubjectId,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  Object.defineProperty(api, 'normalizeTopicIdValue', {
    value: normalizeTopicIdValue,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  target[namespace] = api;

  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
