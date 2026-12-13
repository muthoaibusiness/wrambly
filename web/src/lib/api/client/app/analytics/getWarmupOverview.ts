import type { WarmupOverview } from "@/lib/api/models/app/analytics/WarmupAnalytics";
import Request from "../../Request";

// Workspace warmup totals, daily series and per-mailbox rows in one request. from/to are YYYY-MM-DD.
export default async function getWarmupOverview(from: string, to: string): Promise<WarmupOverview> {
    const params = new URLSearchParams({ from, to });
    return await Request<WarmupOverview>({
        method: "GET",
        url: `/analytics/warmup/overview?${params.toString()}`,
        authorization: true,
    })
}
