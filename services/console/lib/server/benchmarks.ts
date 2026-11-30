import { readdir, readFile, stat } from "node:fs/promises";
import path from "node:path";

export interface ResultFile {
  name: string;
  modified: string;
  /** Flat numeric/string metrics from the file's top-level "metrics" object, if it has one. */
  metrics: Record<string, string | number>;
}

/**
 * Raw eval results written by `vigil-eval` (Phase 9) to evals/results/*.json. Only real result
 * files are shown, newest first; nothing is computed or estimated here (CLAUDE.md §2.5).
 */
export async function readResults(
  dir: string = process.env.EVAL_RESULTS_DIR ?? path.join(process.cwd(), "../../evals/results"),
): Promise<ResultFile[]> {
  let names: string[];
  try {
    names = (await readdir(dir)).filter((n) => n.endsWith(".json"));
  } catch {
    return [];
  }
  const files = await Promise.all(
    names.map(async (name) => {
      const full = path.join(dir, name);
      const [info, text] = await Promise.all([stat(full), readFile(full, "utf8")]);
      let metrics: Record<string, string | number> = {};
      try {
        const parsed = JSON.parse(text) as { metrics?: Record<string, unknown> };
        metrics = Object.fromEntries(
          Object.entries(parsed.metrics ?? {}).filter(
            (e): e is [string, string | number] =>
              typeof e[1] === "number" || typeof e[1] === "string",
          ),
        );
      } catch {
        // not a results file we understand; still listed
      }
      return { name, modified: info.mtime.toISOString(), metrics };
    }),
  );
  return files.sort((a, b) => b.modified.localeCompare(a.modified));
}
