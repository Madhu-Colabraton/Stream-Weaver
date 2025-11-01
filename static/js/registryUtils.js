(function registerRegistryUtilsModule(root) {
  const sharedGlobals =
    (typeof root.StreamWeaverSharedGlobals === 'object' && root.StreamWeaverSharedGlobals) ||
    (typeof require === 'function'
      ? (() => {
          try {
            return require('./sharedGlobals');
          } catch (error) {
            return null;
          }
        })()
      : null);

  if (!sharedGlobals || typeof sharedGlobals.getGlobalTarget !== 'function') {
    throw new Error('StreamWeaverSharedGlobals.getGlobalTarget is not available');
  }

  const target = sharedGlobals.getGlobalTarget(root);
  const namespace = 'StreamWeaverRegistryUtils';

  function normalizeSchemaIdValue(candidate) {
    if (candidate === undefined || candidate === null) {
      return null;
    }
    if (typeof candidate === 'number') {
      return candidate;
    }
    if (typeof candidate === 'bigint') {
      return Number(candidate);
    }
    if (typeof candidate === 'string') {
      const trimmed = candidate.trim();
      return trimmed ? Number(trimmed) : null;
    }
    if (typeof candidate === 'object' && candidate) {
      if (Object.prototype.hasOwnProperty.call(candidate, 'schema_id')) {
        return normalizeSchemaIdValue(candidate.schema_id);
      }
      if (Object.prototype.hasOwnProperty.call(candidate, 'schemaId')) {
        return normalizeSchemaIdValue(candidate.schemaId);
      }
      if (Object.prototype.hasOwnProperty.call(candidate, 'id')) {
        return normalizeSchemaIdValue(candidate.id);
      }
    }
    return null;
  }

  function normalizeSubjectId(value) {
    if (value === undefined || value === null) {
      return null;
    }
    if (typeof value === 'number') {
      return value;
    }
    if (typeof value === 'bigint') {
      return Number(value);
    }
    if (typeof value === 'string') {
      const trimmed = value.trim();
      return trimmed ? Number(trimmed) : null;
    }
    if (typeof value === 'object' && value) {
      if (Object.prototype.hasOwnProperty.call(value, 'subject_id')) {
        return normalizeSubjectId(value.subject_id);
      }
      if (Object.prototype.hasOwnProperty.call(value, 'subjectId')) {
        return normalizeSubjectId(value.subjectId);
      }
    }
    return null;
  }

  const existing =
    typeof target[namespace] === 'object' && target[namespace] !== null
      ? target[namespace]
      : {};

  const api = {
    ...existing,
    normalizeSchemaIdValue,
    normalizeSubjectId,
  };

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

  target[namespace] = api;

  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
