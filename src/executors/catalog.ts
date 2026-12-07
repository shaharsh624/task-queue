import fs from "fs";
import path from "path";
import { JOB_TYPE_KINDS } from "../job/types";
import { QUERY_NAME_RE, scriptNameProblem } from "./validate";

// What a job type can reference, for the dashboard's dropdowns: the
// scripts and saved queries present in this process's folders. Read
// from disk on each call (they're small, and adding a file shouldn't
// need a restart). The API and the workers run from the same checkout
// locally; in a real deployment these folders ship with the worker image.
//
// Kept apart from index.ts so the API can import it without pulling in
// pg or nodemailer.

const ROOT = path.resolve(__dirname, "../..");

export function listCatalog(): { kinds: readonly string[]; scripts: string[]; queries: string[] } {
  const scripts = listDir(process.env.SCRIPTS_DIR ?? path.join(ROOT, "scripts")).filter((f) => scriptNameProblem(f) === null);
  const queries = listDir(process.env.QUERIES_DIR ?? path.join(ROOT, "queries")).filter((f) => QUERY_NAME_RE.test(f));
  return { kinds: JOB_TYPE_KINDS, scripts, queries };
}

function listDir(dir: string): string[] {
  try {
    return fs
      .readdirSync(dir, { withFileTypes: true })
      .filter((d) => d.isFile())
      .map((d) => d.name)
      .sort();
  } catch {
    return [];
  }
}
