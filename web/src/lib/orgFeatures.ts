import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { organizationsQuery } from "@/lib/api/hooks/app/organizations/useOrganizations";
import { useAppStore } from "@/stores";

// Tabs a workspace can hide, keyed like the backend's models.OrgFeatureKeys.
export const ORG_FEATURES = [
    { key: "leads", label: "Lead finder", prefix: "/app/leads" },
    { key: "forms", label: "Forms", prefix: "/app/forms" },
    { key: "reports", label: "Reports", prefix: "/app/reports" },
    { key: "deliverability", label: "Deliverability", prefix: "/app/deliverability" },
    { key: "placement", label: "Placement tests", prefix: "/app/placement" },
    { key: "crm", label: "CRM", prefix: "/app/crm" },
    { key: "integrations", label: "Integrations", prefix: "/app/integrations" },
    { key: "automations", label: "Automations", prefix: "/app/automations" },
] as const;

export function featureForPath(pathname: string): string | undefined {
    return ORG_FEATURES.find((f) => pathname === f.prefix || pathname.startsWith(`${f.prefix}/`))?.key;
}

/** The tabs the current workspace has hidden. Read from the org list the dashboard boots with. */
export function useDisabledFeatures(): ReadonlySet<string> {
    const id = useAppStore((s) => s.currentOrganization?.id);
    const { data } = useQuery(organizationsQuery);
    const list = data?.find((o) => o.id === id)?.disabled_features;
    return useMemo(() => new Set(list ?? []), [list]);
}
