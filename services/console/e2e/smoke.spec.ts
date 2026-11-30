import { expect, test } from "@playwright/test";

// Console smoke test: the three screens render against the live stack and the SSE stream connects.
// No LLM involved.

test("incidents list renders and the live stream connects", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Incidents" })).toBeVisible();
  await expect(page.getByTestId("live-indicator")).toHaveAttribute("data-connected", "true");
  await expect(page.getByRole("link", { name: "Benchmarks" })).toBeVisible();
});

test("benchmarks page shows only real results", async ({ page }) => {
  await page.goto("/benchmarks");
  await expect(page.getByRole("heading", { name: "Benchmarks" })).toBeVisible();
  // Either a results table or the honest empty state; never placeholder numbers.
  await expect(page.getByTestId("benchmarks-empty").or(page.getByText("Latest run"))).toBeVisible();
});

test("an incident's detail page shows its state history and timeline", async ({
  page,
  request,
}) => {
  const incidents = (await (await request.get("/api/incidents")).json()) as {
    incidentId: string;
  }[];
  test.skip(incidents.length === 0, "no incidents in this stack yet");
  await page.goto(`/incidents/${incidents[0]!.incidentId}`);
  await expect(page.getByLabel("State history")).toBeVisible();
  await expect(page.getByText("Investigation")).toBeVisible();
});

test("unknown incident is a 404 page", async ({ page }) => {
  const res = await page.goto("/incidents/inc-does-not-exist");
  expect(res?.status()).toBe(404);
  await expect(page.getByRole("heading", { name: "Not found" })).toBeVisible();
});
