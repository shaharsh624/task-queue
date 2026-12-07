// Test fixture: never finishes, ignores polite signals, and starts a
// grandchild that does the same. Writes both pids to the file given as
// the first argument, so the test can check that a timeout killed the
// WHOLE tree, not just this process.
//
// On Windows the grandchild is started `detached`. Node (libuv) puts
// every non-detached child it spawns into a kill-on-close job object, so
// a plain Node grandchild would die with this process anyway and the
// test couldn't tell a tree kill from killing only the direct child.
// Detached models what a Python/bash/PowerShell script's subprocess is:
// not tied to its parent's lifetime. (On Unix it stays in the process
// group, as a shell script's subprocess would; a setsid'd grandchild
// escapes a group kill, a documented limit.)
const { spawn } = require("child_process");
const fs = require("fs");

const forever = "process.on('SIGTERM', () => {}); setInterval(() => {}, 1000);";
const grandchild = spawn(process.execPath, ["-e", forever], {
  stdio: "ignore",
  windowsHide: true,
  detached: process.platform === "win32",
});
fs.writeFileSync(process.argv[2], JSON.stringify({ child: process.pid, grandchild: grandchild.pid }));
process.on("SIGTERM", () => {});
setInterval(() => {}, 1000);
