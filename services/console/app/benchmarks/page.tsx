import { Card, CardBody, CardHeader, CardTitle } from "@/components/ui/card";
import { readResults } from "@/lib/server/benchmarks";

export const dynamic = "force-dynamic";
export const metadata = { title: "Benchmarks" };

export default async function BenchmarksPage() {
  const results = await readResults();
  const latest = results[0];
  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Benchmarks</h1>
        <p className="mt-1 text-sm text-muted">
          Raw results from eval runs (evals/results). Numbers appear only after a real run.
        </p>
      </div>
      {!latest ? (
        <Card>
          <CardBody className="py-12 text-center text-sm text-muted" data-testid="benchmarks-empty">
            No eval results yet. <code className="font-mono text-zinc-300">make eval</code> writes
            them in Phase 9.
          </CardBody>
        </Card>
      ) : (
        <Card>
          <CardHeader>
            <CardTitle>Latest run</CardTitle>
            <span className="font-mono text-xs text-muted">{latest.name}</span>
          </CardHeader>
          <CardBody className="p-0">
            <table className="w-full text-sm">
              <tbody>
                {Object.entries(latest.metrics).map(([k, v]) => (
                  <tr key={k} className="border-b border-line/60 last:border-0">
                    <td className="px-4 py-2 text-muted">{k}</td>
                    <td className="tabular px-4 py-2 text-right font-mono">{v}</td>
                  </tr>
                ))}
                {Object.keys(latest.metrics).length === 0 && (
                  <tr>
                    <td className="px-4 py-6 text-center text-muted">
                      This file has no top-level metrics.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </CardBody>
        </Card>
      )}
    </div>
  );
}
