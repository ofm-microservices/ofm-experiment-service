export function registrationEventOutcome(message, sessionID, phase) {
  if (!message || message.aggregate_id !== sessionID) return 'ignore';
  if (message.type === 'registration.failed') return 'failed';
  if (phase === 'code_sent' && message.type === 'registration.code_sent') return 'code_sent';
  if (phase === 'terminal' && message.type === 'registration.completed') return 'completed';
  return 'ignore';
}
