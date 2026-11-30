// Shared by the tests only; never imported by the page.
import type { Alert } from "./alerts";

/** An alert as the API sends it: the warm cooler of the simulated day (store 12:49). */
export const alert = (over: Partial<Alert> = {}): Alert => ({
  rule: "cooler_warm",
  assetId: "COOLER-01",
  evidenceFrom: "2026-11-23T11:47:00+00:00",
  raisedAt: "2026-11-23T12:49:00+00:00",
  severity: "critical",
  detail: { limit_c: 5.0, minutes: 45, defrost_max_minutes: 40 },
  createdAt: "2026-11-30T18:44:00+00:00",
  ...over,
});
