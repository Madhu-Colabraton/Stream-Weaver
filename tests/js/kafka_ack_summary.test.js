const { test } = require('node:test');
const assert = require('node:assert/strict');
const { loadAppSandbox } = require('./helpers/app_sandbox');

test('Kafka ack summary retains long failure reason in status message', () => {
  const sandbox = loadAppSandbox();
  const { buildAckMessages, document, setStatus } = sandbox;
  const statusMsg = document.getElementById('statusMsg');

  const kafkaErrorReason = `KafkaError{code=_INVALID_ARG,val=-186,str="Failed to create producer: Invalid sasl.kerberos.kinit.cmd value: Property not available: "sasl.kerberos.keytab""}`;
  const ack = {
    kafka: {
      status: 'skipped',
      reason: kafkaErrorReason,
    },
  };

  const messages = buildAckMessages(ack);
  assert.equal(Array.isArray(messages), true);
  assert.equal(messages.length, 1);

  const [kafkaMessage] = messages;
  assert.equal(
    kafkaMessage,
    `Kafka delivery skipped (${kafkaErrorReason}).`,
  );

  const finalMessage = `Message failed. ${kafkaMessage}`;
  setStatus(finalMessage, 'err');

  assert.equal(statusMsg.textContent, finalMessage);
  assert.equal(statusMsg.textContent.includes(kafkaErrorReason), true);
});
