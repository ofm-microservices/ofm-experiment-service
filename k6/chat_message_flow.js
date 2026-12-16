function successful(response) {
  return Boolean(response) && response.status >= 200 && response.status < 300;
}

// createChatMessageBeforeDelivery keeps the chat mutation in the order's open
// state, before delivery and the buyer's terminal outcome close the chat.
export function createChatMessageBeforeDelivery(create, extractID, edit, remove) {
  const created = create();
  if (!successful(created)) return { ok: false, stage: 'create', response: created };

  const messageID = extractID(created);
  if (!messageID) return { ok: false, stage: 'identify', response: created };

  const updated = edit(messageID);
  if (!successful(updated)) return { ok: false, stage: 'edit', response: updated, messageID };

  const deleted = remove(messageID);
  if (!successful(deleted)) return { ok: false, stage: 'delete', response: deleted, messageID };

  return { ok: true, stage: 'complete', messageID, response: deleted };
}
