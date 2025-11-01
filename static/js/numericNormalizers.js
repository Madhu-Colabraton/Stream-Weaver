(function registerNumericNormalizersModule(root) {
  const target =
    typeof root === 'object' && root
      ? root
      : typeof globalThis === 'object' && globalThis
        ? globalThis
        : typeof window === 'object' && window
          ? window
          : {};

  const namespace = 'StreamWeaverNumericNormalizers';
  const existing =
    typeof target[namespace] === 'object' && target[namespace] !== null
      ? target[namespace]
      : {};

  function createNumericNormalizer(candidateKeys = []) {
    const keys = Array.isArray(candidateKeys) ? candidateKeys : [];

    function normalizer(value) {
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
        for (const key of keys) {
          if (Object.prototype.hasOwnProperty.call(value, key)) {
            return normalizer(value[key]);
          }
        }
      }

      return null;
    }

    return normalizer;
  }

  const api = {
    ...existing,
    createNumericNormalizer,
  };

  Object.defineProperty(api, 'createNumericNormalizer', {
    value: createNumericNormalizer,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  target[namespace] = api;

  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
