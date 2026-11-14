
export function parseEventMessage(rawValue) {
  let payload;

  try {
    payload = JSON.parse(rawValue?.toString() ?? "");
  } catch {
    const error = new Error("Kafka message contains invalid JSON");
    error.code = "INVALID_JSON";
    throw error;
  }

  if (
    !payload ||
    typeof payload !== "object" ||
    Array.isArray(payload) ||
    payload.messageVersion !== 1 ||
    typeof payload.eventId !== "string" ||
    typeof payload.tenantId !== "string"
  ) {
    const error = new Error("Invalid EventRelay Kafka message structure");
    error.code = "INVALID_EVENT_MESSAGE";
    throw error;
  }

  const uuidPattern =
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

  if (
    !uuidPattern.test(payload.eventId) ||
    !uuidPattern.test(payload.tenantId)
  ) {
    const error = new Error("Event ID or tenant ID is not a valid UUID");
    error.code = "INVALID_UUID";
    throw error;
  }

  return payload;
}

export async function processDeliveryMessage({
  topic,
  partition,
  message,
  createDeliveries,
  publishDeadLetter,
  commitOffset,
}) {
  async function quarantine(error) {
    await publishDeadLetter({
      sourceTopic: topic,
      partition,
      offset: message.offset,
      key: message.key,
      originalValue: message.value,
      errorCode: error.code || "INVALID_EVENT_MESSAGE",
      errorMessage: error.message,
    });

    await commitOffset({
      topic,
      partition,
      offset: message.offset,
    });

    return {
      status: "dead_lettered",
      errorCode: error.code,
    };
  }

  let payload;

  try {
    payload = parseEventMessage(message.value);
  } catch (error) {
    return quarantine(error);
  }

  let result;

  try {
    result = await createDeliveries({
      tenantId: payload.tenantId,
      eventId: payload.eventId,
    });
  } catch (error) {
    if (error.code !== "EVENT_NOT_FOUND") {
      throw error;
    }

    return quarantine(error);
  }

  await commitOffset({
    topic,
    partition,
    offset: message.offset,
  });

  return {
    status: "processed",
    result,
  };
}
