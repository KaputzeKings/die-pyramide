import { defineConfig, exports } from "cf/config";
import * as entrypoint from "./src/index.ts" with { type: "cf-worker" };

export default defineConfig({
	accountId: "09d5d7990eaa4d2416d1a9d67a508eba",
	worker: {
		name: "die-pyramide-relay",
		compatibilityDate: "2026-12-17",
		entrypoint,
		observability: {
			enabled: true,
			logs: { enabled: true },
			traces: { enabled: true, headSamplingRate: 0.05 },
			issues: { enabled: true },
		},
		exports: {
			RoomDO: exports.durableObject({ storage: "sqlite" }),
		},
	},
});
