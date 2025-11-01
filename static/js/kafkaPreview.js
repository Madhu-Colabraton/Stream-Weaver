(function registerKafkaPreviewModule(globalObject) {
  const globalTarget =
    typeof globalObject === 'object' && globalObject !== null
      ? globalObject
      : typeof globalThis === 'object' && globalThis !== null
        ? globalThis
        : typeof window === 'object' && window !== null
          ? window
          : {};

  const messageIdUtils =
    (typeof globalTarget.StreamWeaverMessageIdUtils === 'object' &&
    globalTarget.StreamWeaverMessageIdUtils !== null
      ? globalTarget.StreamWeaverMessageIdUtils
      : null) ||
    (typeof require === 'function'
      ? (() => {
          try {
            return require('./messageIdUtils');
          } catch (error) {
            return null;
          }
        })()
      : null);

  function resolveNormaliseMessageIdValue() {
    const candidates = [];

    const addCandidate = (candidate) => {
      if (typeof candidate === 'function') {
        candidates.push(candidate);
      }
    };

    if (messageIdUtils && typeof messageIdUtils === 'object') {
      addCandidate(messageIdUtils.normaliseMessageIdValue);
      if (typeof messageIdUtils.getNormaliseMessageIdValue === 'function') {
        addCandidate(messageIdUtils.getNormaliseMessageIdValue());
      }
      addCandidate(messageIdUtils.default);
    }

    addCandidate(globalTarget.StreamWeaverNormaliseMessageIdValue);

    if (typeof require === 'function') {
      try {
        const requiredMessageIdUtils = require('./messageIdUtils');
        addCandidate(requiredMessageIdUtils);
        if (requiredMessageIdUtils && typeof requiredMessageIdUtils === 'object') {
          addCandidate(requiredMessageIdUtils.normaliseMessageIdValue);
          if (typeof requiredMessageIdUtils.getNormaliseMessageIdValue === 'function') {
            addCandidate(requiredMessageIdUtils.getNormaliseMessageIdValue());
          }
          addCandidate(requiredMessageIdUtils.default);
        }
      } catch (error) {
        // Swallow module resolution errors so the preview can continue operating.
      }
    }

    for (const candidate of candidates) {
      if (typeof candidate === 'function') {
        return candidate;
      }
    }

    return (messageId) => (messageId === undefined || messageId === null ? null : messageId);
  }

  const normaliseMessageIdValue = resolveNormaliseMessageIdValue();

  const NAMESPACE = 'StreamWeaverKafkaPreview';
  const KAFKA_PREVIEW_PLACEHOLDER = '// Kafka payload preview will appear here.';
  const KAFKA_PREVIEW_ERROR_TEXT = 'Unable to render payload preview.';

  const noop = () => {};

  function initKafkaPreview(options = {}) {
    const {
      kafkaMessagePreview = null,
      kafkaPreviewTooltip = null,
      kafkaMessageIdLabel = null,
      kafkaPreviewSection = null,
      kafkaPreviewToggle = null,
      consumerState = null,
      CURRENT = null,
      removeAttributeIfPossible = noop,
    } = options;

    const helpers = {
      removeAttributeIfPossible:
        typeof removeAttributeIfPossible === 'function' ? removeAttributeIfPossible : noop,
    };

    const shared = {
      kafkaMessagePreview,
      kafkaPreviewTooltip,
      kafkaMessageIdLabel,
      kafkaPreviewSection,
      kafkaPreviewToggle,
      consumerState,
      CURRENT,
    };

    let kafkaPreviewToggleHoverActive = false;
    let kafkaPreviewTooltipHoverActive = false;
    let kafkaPreviewPinnedActive = false;

    function applyKafkaPreviewText(text) {
      if (!shared.kafkaMessagePreview) {
        return;
      }
      shared.kafkaMessagePreview.textContent = text;
      shared.kafkaMessagePreview.scrollTop = 0;
      shared.kafkaMessagePreview.scrollLeft = 0;
    }

    function updateKafkaMessageIdLabel(messageId) {
      const label = shared.kafkaMessageIdLabel;
      if (!label) {
        return;
      }

      const normalizedId = normaliseMessageIdValue(messageId);

      if (normalizedId === null || normalizedId === undefined || normalizedId === '') {
        label.textContent = '';
        if ('hidden' in label) {
          label.hidden = true;
        }
        label.setAttribute('hidden', '');
        label.setAttribute('aria-hidden', 'true');
        return;
      }

      const labelText =
        typeof normalizedId === 'bigint'
          ? `Message ID: ${normalizedId.toString()}`
          : `Message ID: ${String(normalizedId)}`;
      label.textContent = labelText;
      if ('hidden' in label) {
        label.hidden = false;
      }
      helpers.removeAttributeIfPossible(label, 'hidden');
      label.setAttribute('aria-hidden', 'false');
    }

    function syncKafkaPreviewTooltipText(tipText) {
      const tooltip = shared.kafkaPreviewTooltip;
      if (!tooltip) {
        return;
      }

      const safeText = typeof tipText === 'string' ? tipText : '';
      tooltip.textContent = safeText;

      if (!safeText.trim()) {
        setKafkaPreviewPinned(false);
        kafkaPreviewToggleHoverActive = false;
        kafkaPreviewTooltipHoverActive = false;
        if (
          typeof document !== 'undefined' &&
          document.activeElement === tooltip &&
          shared.kafkaMessagePreview &&
          typeof shared.kafkaMessagePreview.focus === 'function'
        ) {
          shared.kafkaMessagePreview.focus();
        }
      }

      updateKafkaPreviewTooltipVisibility();
    }

    function setKafkaPreviewTip(tipText) {
      syncKafkaPreviewTooltipText(tipText);
    }

    function clearKafkaPreview() {
      applyKafkaPreviewText(KAFKA_PREVIEW_PLACEHOLDER);
      const preview = shared.kafkaMessagePreview;
      if (preview) {
        if (preview.dataset && 'tip' in preview.dataset) {
          delete preview.dataset.tip;
        }
        helpers.removeAttributeIfPossible(preview, 'data-tip');
        if (preview.classList && typeof preview.classList.remove === 'function') {
          preview.classList.remove('has-tip');
        }
      }
      updateKafkaMessageIdLabel(null);
      setKafkaPreviewTip('');
    }

    function updateKafkaPreviewTooltipVisibility() {
      const tooltip = shared.kafkaPreviewTooltip;
      const section = shared.kafkaPreviewSection;
      if (!tooltip || !section) {
        return;
      }

      const tipText = tooltip.textContent || '';
      const hasContent = tipText.trim().length > 0;
      const shouldShow =
        hasContent &&
        (kafkaPreviewPinnedActive ||
          kafkaPreviewToggleHoverActive ||
          kafkaPreviewTooltipHoverActive);

      const toggle = shared.kafkaPreviewToggle;
      if (toggle) {
        if (typeof toggle.disabled === 'boolean') {
          toggle.disabled = !hasContent;
        } else if (!hasContent && typeof toggle.setAttribute === 'function') {
          toggle.setAttribute('disabled', '');
        } else if (hasContent) {
          helpers.removeAttributeIfPossible(toggle, 'disabled');
        }
        toggle.setAttribute('aria-expanded', shouldShow ? 'true' : 'false');
        if (typeof toggle.classList?.toggle === 'function') {
          toggle.classList.toggle('is-active', shouldShow);
        }
      }

      tooltip.setAttribute('aria-hidden', shouldShow ? 'false' : 'true');
      if (shouldShow) {
        section.classList.add('showing-preview-tip');
      } else {
        section.classList.remove('showing-preview-tip');
      }
    }

    function setKafkaPreviewPinned(nextState) {
      const desired = Boolean(nextState);
      if (kafkaPreviewPinnedActive === desired) {
        return;
      }
      kafkaPreviewPinnedActive = desired;
      updateKafkaPreviewTooltipVisibility();
    }

    function cloneConsumerPreviewValue(value) {
      if (value === null || typeof value !== 'object') {
        return value;
      }

      if (typeof structuredClone === 'function') {
        try {
          return structuredClone(value);
        } catch {
          // Ignore structuredClone failures and fall back to manual cloning.
        }
      }

      const memo = typeof WeakMap === 'function' ? new WeakMap() : new Map();
      const hasArrayBuffer = typeof ArrayBuffer !== 'undefined';

      const cloneDeep = (input) => {
        if (input === null || typeof input !== 'object') {
          return input;
        }

        if (memo.has(input)) {
          return memo.get(input);
        }

        if (Array.isArray(input)) {
          const arr = new Array(input.length);
          memo.set(input, arr);
          for (let i = 0; i < input.length; i += 1) {
            arr[i] = cloneDeep(input[i]);
          }
          return arr;
        }

        if (input instanceof Date) {
          const copy = new Date(input.getTime());
          memo.set(input, copy);
          return copy;
        }

        if (input instanceof RegExp) {
          const copy = new RegExp(input.source, input.flags);
          memo.set(input, copy);
          return copy;
        }

        if (
          hasArrayBuffer &&
          typeof ArrayBuffer.isView === 'function' &&
          ArrayBuffer.isView(input)
        ) {
          const Ctor = input.constructor;
          try {
            const copy = new Ctor(input);
            memo.set(input, copy);
            return copy;
          } catch {
            if (typeof input.slice === 'function') {
              try {
                const copy = input.slice();
                memo.set(input, copy);
                return copy;
              } catch {
                // ignore typed array slice failures
              }
            }
          }
        }

        if (hasArrayBuffer && input instanceof ArrayBuffer && typeof input.slice === 'function') {
          const copy = input.slice(0);
          memo.set(input, copy);
          return copy;
        }

        if (input instanceof Map) {
          const mapClone = new Map();
          memo.set(input, mapClone);
          input.forEach((mapValue, mapKey) => {
            const clonedKey = mapKey && typeof mapKey === 'object' ? cloneDeep(mapKey) : mapKey;
            mapClone.set(clonedKey, cloneDeep(mapValue));
          });
          return mapClone;
        }

        if (input instanceof Set) {
          const setClone = new Set();
          memo.set(input, setClone);
          input.forEach((item) => {
            setClone.add(cloneDeep(item));
          });
          return setClone;
        }

        const proto = Object.getPrototypeOf(input);
        const objectTag = Object.prototype.toString.call(input);
        const isPlainObject =
          proto === Object.prototype || proto === null || objectTag === '[object Object]';
        if (isPlainObject) {
          const obj = {};
          memo.set(input, obj);
          const keys = Object.keys(input);
          for (let i = 0; i < keys.length; i += 1) {
            const key = keys[i];
            obj[key] = cloneDeep(input[key]);
          }
          return obj;
        }

        try {
          const jsonClone = JSON.parse(JSON.stringify(input));
          memo.set(input, jsonClone);
          return jsonClone;
        } catch {
          // ignore JSON clone failures and fall through to returning the original reference
        }

        return input;
      };

      return cloneDeep(value);
    }

    function stringifyJsonValue(value, space = undefined) {
      if (typeof JSON !== 'object' || typeof JSON.stringify !== 'function') {
        return null;
      }

      const seen = typeof WeakSet === 'function' ? new WeakSet() : new Set();

      const register = (candidate) => {
        if (!candidate || typeof candidate !== 'object') {
          return false;
        }
        if (seen.has(candidate)) {
          return true;
        }
        seen.add(candidate);
        return false;
      };

      try {
        return JSON.stringify(
          value,
          function stringifyPreviewReplacer(key, nestedValue) {
            if (typeof nestedValue === 'bigint') {
              return nestedValue.toString();
            }
            if (nestedValue && typeof nestedValue === 'object') {
              if (register(nestedValue)) {
                return '[Circular]';
              }
            }
            return nestedValue;
          },
          space
        );
      } catch {
        return null;
      }
    }

    function stringifyConsumerPreviewValue(value, space = undefined) {
      return stringifyJsonValue(value, space);
    }

    function refreshKafkaConsumerPreview() {
      const consumer = shared.consumerState;
      if (!consumer || !consumer.renderedMessageActive) {
        if (consumer) {
          consumer.renderedPreviewText = '';
          consumer.renderedPreviewTip = '';
          consumer.renderedMessageValue = null;
          consumer.renderedMessageId = null;
        }
        clearKafkaPreview();
        updateKafkaMessageIdLabel(null);
        return { ok: false, reason: 'no-message' };
      }

      const previewText =
        typeof consumer.renderedPreviewText === 'string' ? consumer.renderedPreviewText : '';
      applyKafkaPreviewText(previewText);

      const tipText =
        typeof consumer.renderedPreviewTip === 'string' ? consumer.renderedPreviewTip : '';
      setKafkaPreviewTip(tipText);

      updateKafkaMessageIdLabel(consumer.renderedMessageId);

      const payloadClone = cloneConsumerPreviewValue(consumer.renderedMessageValue);

      return {
        ok: true,
        payload: payloadClone,
        messageId: consumer.renderedMessageId ?? null,
      };
    }

    if (shared.kafkaMessagePreview) {
      const initialPreview = (shared.kafkaMessagePreview.textContent || '').trim();
      if (
        !initialPreview ||
        initialPreview === KAFKA_PREVIEW_PLACEHOLDER ||
        initialPreview === KAFKA_PREVIEW_ERROR_TEXT
      ) {
        setKafkaPreviewTip('');
      }
    }

    if (shared.kafkaPreviewToggle && shared.kafkaPreviewTooltip && shared.kafkaPreviewSection) {
      const handleToggleEnter = () => {
        if (shared.kafkaPreviewToggle.disabled) {
          return;
        }
        kafkaPreviewToggleHoverActive = true;
        updateKafkaPreviewTooltipVisibility();
      };
      const handleToggleLeave = () => {
        if (shared.kafkaPreviewToggle.disabled) {
          kafkaPreviewToggleHoverActive = false;
          updateKafkaPreviewTooltipVisibility();
          return;
        }
        kafkaPreviewToggleHoverActive = false;
        updateKafkaPreviewTooltipVisibility();
      };
      const handleTooltipEnter = () => {
        kafkaPreviewTooltipHoverActive = true;
        updateKafkaPreviewTooltipVisibility();
      };
      const handleTooltipLeave = () => {
        kafkaPreviewTooltipHoverActive = false;
        updateKafkaPreviewTooltipVisibility();
      };

      shared.kafkaPreviewToggle.addEventListener('mouseenter', handleToggleEnter);
      shared.kafkaPreviewToggle.addEventListener('mouseleave', handleToggleLeave);
      shared.kafkaPreviewToggle.addEventListener('focus', handleToggleEnter);
      shared.kafkaPreviewToggle.addEventListener('blur', handleToggleLeave);

      shared.kafkaPreviewTooltip.addEventListener('mouseenter', handleTooltipEnter);
      shared.kafkaPreviewTooltip.addEventListener('mouseleave', handleTooltipLeave);
      shared.kafkaPreviewTooltip.addEventListener('focus', handleTooltipEnter);
      shared.kafkaPreviewTooltip.addEventListener('blur', handleTooltipLeave);
    }

    if (shared.kafkaPreviewTooltip) {
      shared.kafkaPreviewTooltip.addEventListener('keydown', (event) => {
        if (event.key === 'Escape') {
          kafkaPreviewTooltipHoverActive = false;
          kafkaPreviewToggleHoverActive = false;
          setKafkaPreviewPinned(false);
          if (
            shared.kafkaMessagePreview &&
            typeof shared.kafkaMessagePreview.focus === 'function'
          ) {
            if (
              shared.kafkaPreviewToggle &&
              typeof shared.kafkaPreviewToggle.focus === 'function'
            ) {
              shared.kafkaPreviewToggle.focus();
            } else {
              shared.kafkaMessagePreview.focus();
            }
          }
        }
      });
    }

    if (shared.kafkaPreviewToggle && shared.kafkaPreviewTooltip) {
      shared.kafkaPreviewToggle.addEventListener('click', (event) => {
        event.preventDefault();
        if (shared.kafkaPreviewToggle.disabled) {
          return;
        }
        const tipText = shared.kafkaPreviewTooltip.textContent || '';
        if (!tipText.trim()) {
          setKafkaPreviewPinned(false);
          return;
        }
        const next = !kafkaPreviewPinnedActive;
        setKafkaPreviewPinned(next);
        if (next && typeof shared.kafkaPreviewTooltip.focus === 'function') {
          shared.kafkaPreviewTooltip.focus();
        }
        if (
          !next &&
          shared.kafkaMessagePreview &&
          typeof shared.kafkaMessagePreview.focus === 'function'
        ) {
          shared.kafkaMessagePreview.focus();
        }
      });
    }

    updateKafkaPreviewTooltipVisibility();

    return {
      KAFKA_PREVIEW_PLACEHOLDER,
      KAFKA_PREVIEW_ERROR_TEXT,
      applyKafkaPreviewText,
      normaliseMessageIdValue,
      updateKafkaMessageIdLabel,
      clearKafkaPreview,
      updateKafkaPreviewTooltipVisibility,
      setKafkaPreviewTip,
      setKafkaPreviewPinned,
      cloneConsumerPreviewValue,
      stringifyJsonValue,
      stringifyConsumerPreviewValue,
      refreshKafkaConsumerPreview,
    };
  }

  const moduleExports = {
    initKafkaPreview,
    KAFKA_PREVIEW_PLACEHOLDER,
    KAFKA_PREVIEW_ERROR_TEXT,
    normaliseMessageIdValue,
  };

  if (
    typeof module === 'object' &&
    module !== null &&
    typeof module.exports === 'object' &&
    module.exports !== null
  ) {
    module.exports = moduleExports;
  }

  globalTarget[NAMESPACE] = moduleExports;
})(typeof globalThis !== 'undefined' ? globalThis : undefined);
