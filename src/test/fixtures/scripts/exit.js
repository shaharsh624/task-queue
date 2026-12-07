// Test fixture: exits with the code given as the first argument.
const code = Number(process.argv[2] ?? 1);
console.error(`exiting with ${code} on purpose`);
process.exit(code);
