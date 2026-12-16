export function runChatChecksOnce(done, check) {
  if (!done) check();
  return true;
}
