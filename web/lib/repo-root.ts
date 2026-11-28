import fs from "node:fs";
import path from "node:path";

/**
 * The Next.js app lives in <repo>/web, while the Go module lives in
 * <repo>/backend. The node binary must run from the repository root so it uses
 * <repo>/data for its WAL, so locate the directory that contains
 * backend/go.mod rather than the module directory itself.
 */
export function findRepoRoot(): string {
  let dir = process.cwd();
  for (let depth = 0; depth < 8; depth += 1) {
    if (fs.existsSync(path.join(dir, "backend", "go.mod"))) {
      return dir;
    }
    if (fs.existsSync(path.join(dir, "go.mod"))) {
      // Running from inside backend/: the repository root is its parent.
      return path.basename(dir) === "backend" ? path.dirname(dir) : dir;
    }
    const parent = path.dirname(dir);
    if (parent === dir) {
      break;
    }
    dir = parent;
  }
  return path.resolve(process.cwd(), "..");
}
