// Test fixture (jobTypes.ts): reports exactly what the script received,
// so the test can check stdin, argv, env and what was NOT passed.
let input = "";
process.stdin.on("data", (c) => (input += c));
process.stdin.on("end", () => {
  console.log(
    JSON.stringify({
      stdin: input ? JSON.parse(input) : null,
      argv: process.argv.slice(2),
      token: process.env.TOKEN ?? null,
      effectKey: process.env.TQ_EFFECT_KEY ?? null,
      jobId: process.env.TQ_JOB_ID ?? null,
      leakedSecret: process.env.TQ_SECRET_TEST_TOKEN ?? null,
      leakedDbUrl: process.env.DATABASE_URL ?? null,
    })
  );
});
