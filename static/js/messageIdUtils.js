(function initializeMessageIdUtils(root) {
  const shared =
    root && typeof root.StreamWeaverSharedGlobals === 'object'
      ? root.StreamWeaverSharedGlobals
      : null;

  const target =
    shared && typeof shared.resolveGlobalTarget === 'function'
      ? shared.resolveGlobalTarget(root)
      : typeof globalThis === 'object' && globalThis
        ? globalThis
        : typeof window === 'object' && window
          ? window
          : {};

  function normaliseMessageIdValue(messageId) {
    if (Number.isInteger(messageId) || typeof messageId === 'bigint') {
      return messageId;
    }
    if (typeof messageId === 'string') {
      const trimmed = messageId.trim();
      if (!trimmed) {
        return null;
      }
      const parsed = Number(trimmed);
      if (Number.isInteger(parsed)) {
        return parsed;
      }
      return trimmed;
    }
    return null;
  }

  function getNormaliseMessageIdValue() {
    return normaliseMessageIdValue;
  }

  const namespace = 'StreamWeaverMessageIdUtils';
  const existing =
    target && typeof target[namespace] === 'object' && target[namespace] !== null
      ? target[namespace]
      : {};

  const api = { ...existing };

  Object.defineProperties(api, {
    normaliseMessageIdValue: {
      value: normaliseMessageIdValue,
      enumerable: true,
      configurable: true,
      writable: false,
    },
    getNormaliseMessageIdValue: {
      value: getNormaliseMessageIdValue,
      enumerable: true,
      configurable: true,
      writable: false,
    },
    default: {
      value: normaliseMessageIdValue,
      enumerable: true,
      configurable: true,
      writable: false,
    },
  });

  target[namespace] = api;

  Object.defineProperty(target, 'StreamWeaverNormaliseMessageIdValue', {
    value: normaliseMessageIdValue,
    enumerable: false,
    configurable: true,
    writable: true,
  });

  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
