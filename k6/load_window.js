export function shouldSendBusinessRequests(now, loadDeadline) {
  return now < loadDeadline;
}
