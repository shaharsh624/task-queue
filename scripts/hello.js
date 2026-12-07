// Example script for the `script` job kind.
//
// A job type can run any file in this folder by name (and nothing
// outside it). Contract:
//   stdin   the job payload as JSON
//   env     TQ_JOB_ID, TQ_JOB_ATTEMPT, TQ_EFFECT_KEY (+ the type's env)
//   exit 0  success; stdout is the job's result (parsed if it's JSON)
//   exit 64 bad input: the job dead-letters without retrying
//   other   failure: retried with backoff
//
// Try it: create a type { kind: "script", config: { script: "hello.js" } }
// and enqueue it with payload { "name": "Ada" }.

let input = "";
process.stdin.on("data", (c) => (input += c));
process.stdin.on("end", () => {
  let payload;
  try {
    payload = JSON.parse(input || "{}");
  } catch {
    console.error("payload is not JSON");
    process.exit(64);
  }
  if (typeof payload.name !== "string") {
    console.error("payload.name (a string) is required");
    process.exit(64);
  }
  console.log(JSON.stringify({ greeting: `Hello, ${payload.name}!`, jobId: process.env.TQ_JOB_ID }));
});
