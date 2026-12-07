// Test fixture that must NEVER run: it sits one level ABOVE the test
// scripts folder. A job type naming "../escape.js" has to be refused.
// If it does run, it says so loudly, and the test fails.
console.log(JSON.stringify({ escaped: true }));
