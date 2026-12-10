import type { ComponentType } from "react";
import {
    CableIcon,
    ClipboardListIcon,
    FileBarChartIcon,
    GitBranchIcon,
    MailCheckIcon,
    MapPinnedIcon,
    ShieldCheckIcon,
    ZapIcon,
} from "lucide-react";
import { SectionShell, Toggle } from "../settings/_components/SectionShell";
import { ORG_FEATURES, useDisabledFeatures } from "@/lib/orgFeatures";
import useSetOrgFeature from "@/lib/api/hooks/app/organizations/useSetOrgFeature";
import { usePermission } from "@/hooks/usePermission";

const META: Record<string, { icon: ComponentType<{ className?: string; strokeWidth?: number }>; hint: string }> = {
    leads: { icon: MapPinnedIcon, hint: "Find and import leads" },
    forms: { icon: ClipboardListIcon, hint: "Lead capture forms" },
    reports: { icon: FileBarChartIcon, hint: "Scheduled and shared reports" },
    deliverability: { icon: ShieldCheckIcon, hint: "Authentication and sender health" },
    placement: { icon: MailCheckIcon, hint: "Inbox placement tests" },
    crm: { icon: GitBranchIcon, hint: "Pipelines, deals, tasks and meetings" },
    integrations: { icon: CableIcon, hint: "Connected apps and webhooks" },
    automations: { icon: ZapIcon, hint: "Workflow automations" },
};

export default function ControlWarmblyPage() {
    const off = useDisabledFeatures();
    const set = useSetOrgFeature();
    const canManage = usePermission("MANAGE_SETTINGS");

    return (
        <SectionShell
            title="Control Warmbly"
            description="Choose which tabs this workspace shows. Hiding a tab only removes it from the dashboard. Your data, the API and everything running in the background stay as they are."
        >
            <div className="px-4 pt-2 pb-3 md:px-8 text-[10px] uppercase tracking-[0.14em] text-slate-400">Tab</div>
            <ul className="divide-y divide-slate-200/70 border-y border-slate-200/70">
                {ORG_FEATURES.map((f) => {
                    const { icon: Icon, hint } = META[f.key];
                    const on = !off.has(f.key);
                    return (
                        <li key={f.key} className="flex items-center gap-3 px-4 py-3 md:px-8 hover:bg-slate-50/60 transition-colors">
                            <span className="size-9 shrink-0 rounded-md border border-slate-200 bg-slate-50 flex items-center justify-center text-slate-500">
                                <Icon className="w-4 h-4" strokeWidth={1.8} />
                            </span>
                            <div className="min-w-0 flex-1">
                                <div className="text-[13px] font-medium text-slate-900 leading-tight">{f.label}</div>
                                <div className="text-[11.5px] text-slate-500 leading-tight mt-0.5">
                                    {hint} · {on ? "Shown" : "Hidden"}
                                    {canManage ? "" : " · Managers only"}
                                </div>
                            </div>
                            <Toggle
                                on={on}
                                label={f.label}
                                disabled={!canManage}
                                onChange={(enabled) => set.mutate({ key: f.key, enabled })}
                            />
                        </li>
                    );
                })}
            </ul>
        </SectionShell>
    );
}
