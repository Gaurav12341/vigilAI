import { expect, test } from "@playwright/test";

// The human-in-the-loop step of the Phase 4 loop: approve (or reject) a pending proposal in the
// console. Driven by scripts/demo-phase4.sh with INCIDENT_ID set; skipped otherwise.
const incidentId = process.env.INCIDENT_ID;
const decision = process.env.DECISION === "rejected" ? "rejected" : "approved";

test("a human decides on the pending proposal in the console", async ({ page }) => {
  test.skip(!incidentId, "set INCIDENT_ID to an incident that is AwaitingApproval");
  await page.goto(`/incidents/${incidentId}`);
  const card = page.getByTestId("proposal-card");
  await expect(card).toBeVisible();
  await expect(page.getByTestId("live-indicator")).toHaveAttribute("data-connected", "true");

  await card.getByLabel("Acting as").fill("demo-operator");
  await card.getByLabel("Reason").fill(`demo-phase4: ${decision} in the console`);
  await card.getByTestId(decision === "approved" ? "approve" : "reject").click();

  // The decision travels console → Kafka → orchestrator → Postgres and comes back over SSE.
  await expect(card.getByTestId("decision-note")).toContainText(
    decision === "approved" ? "Approved" : "Rejected",
  );
  await expect(card.getByTestId("decision-note")).toContainText("demo-operator");
  await expect(page.locator("[data-state]").first()).not.toHaveAttribute(
    "data-state",
    "AwaitingApproval",
  );
});
