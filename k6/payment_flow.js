export function paymentIntentAction(paymentID, fallbackAccepted, serviceOwnedID) {
	if (!paymentID) return 'missing';
	if (fallbackAccepted) return 'send_legacy_webhook';
	if (serviceOwnedID) return 'send_webhook';
	return 'invalid';
}

export function gigPublishProjectionComplete(events) {
	return Boolean(events && events['gig.projection_completed']);
}
