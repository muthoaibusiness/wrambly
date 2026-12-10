import { useMutation, useQueryClient } from "@tanstack/react-query";
import type Organization from "@/lib/api/models/app/organizations/Organization";
import setOrgFeature from "@/lib/api/client/app/organizations/setOrgFeature";
import { organizationsQuery } from "./useOrganizations";
import { useAppStore } from "@/stores";

// Optimistic: the toggle flips at once, rolls back on error, then refetches.
export default function useSetOrgFeature() {
    const queryClient = useQueryClient();
    const orgID = useAppStore((s) => s.currentOrganization?.id);

    return useMutation({
        mutationFn: setOrgFeature,
        onMutate: async ({ key, enabled }) => {
            await queryClient.cancelQueries({ queryKey: organizationsQuery.queryKey });
            const prev = queryClient.getQueryData<Organization[]>(organizationsQuery.queryKey);
            queryClient.setQueryData<Organization[]>(organizationsQuery.queryKey, (list) =>
                list?.map((o) => {
                    if (o.id !== orgID) return o;
                    const rest = (o.disabled_features ?? []).filter((k) => k !== key);
                    return { ...o, disabled_features: enabled ? rest : [...rest, key] };
                }),
            );
            return { prev };
        },
        onError: (_e, _v, ctx) => {
            if (ctx?.prev) queryClient.setQueryData(organizationsQuery.queryKey, ctx.prev);
        },
        onSettled: () => queryClient.invalidateQueries({ queryKey: organizationsQuery.queryKey }),
    });
}
