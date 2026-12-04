// Checks each case from cases.py with the official Standard Webhooks JavaScript library, and
// fails if the library accepts a case it should refuse, or refuses one it should accept.
import { Webhook } from "standardwebhooks";

const chunks = [];
for await (const chunk of process.stdin) chunks.push(chunk);
const cases = JSON.parse(Buffer.concat(chunks).toString());

let wrong = 0;
for (const { name, secret, headers, body, valid } of cases) {
  let accepted = true;
  try {
    new Webhook(secret).verify(Buffer.from(body, "base64"), headers);
  } catch {
    accepted = false;
  }
  if (accepted !== valid) wrong += 1;
  console.log(`${accepted === valid ? "ok  " : "FAIL"}  ${name}: ${accepted ? "accepted" : "refused"}`);
}
console.log(`${cases.length - wrong} of ${cases.length} as expected`);
process.exit(wrong ? 1 : 0);
