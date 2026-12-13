import { keepPreviousData, useQuery } from "@tanstack/react-query";
import getWarmupOverview from "@/lib/api/client/app/analytics/getWarmupOverview";

// Under ["analytics", "warmup"], so the realtime warmup and send events refresh it.
export default function useWarmupOverview(from?: string, to?: string) {
    return useQuery({
        queryKey: ["analytics", "warmup", "overview", from ?? "", to ?? ""],
        queryFn: () => getWarmupOverview(from!, to!),
        enabled: !!from && !!to,
        placeholderData: keepPreviousData,
    })
}
