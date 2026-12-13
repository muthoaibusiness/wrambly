import { AlertTriangleIcon, Loader2Icon, RefreshCcwIcon } from "lucide-react";

export type AnalyticsRange = "7d" | "30d" | "90d";
export type AnalyticsTab = "campaigns" | "warmup";

const TABS: { key: AnalyticsTab; label: string }[] = [
    { key: "campaigns", label: "Campaigns" },
    { key: "warmup", label: "Warmup" },
];

export function AnalyticsTabs({ value, onChange }: { value: AnalyticsTab; onChange: (v: AnalyticsTab) => void }) {
    return (
        <div className="inline-flex items-center gap-0.5 rounded-md bg-slate-100 p-0.5" role="tablist" aria-label="Analytics">
            {TABS.map((t) => (
                <button
                    key={t.key}
                    type="button"
                    role="tab"
                    aria-selected={value === t.key}
                    onClick={() => onChange(t.key)}
                    className={`h-7 px-2.5 rounded text-[12px] font-medium transition-colors ${
                        value === t.key ? "bg-white text-slate-900 shadow-sm" : "text-slate-500 hover:text-slate-900"
                    }`}
                >
                    {t.label}
                </button>
            ))}
        </div>
    );
}

export function RangeTabs({ value, onChange }: { value: AnalyticsRange; onChange: (v: AnalyticsRange) => void }) {
    const opts: AnalyticsRange[] = ["7d", "30d", "90d"];
    return (
        <div className="inline-flex items-center gap-0.5 rounded-md bg-slate-100 p-0.5">
            {opts.map((o) => (
                <button
                    key={o}
                    onClick={() => onChange(o)}
                    className={`h-7 px-2.5 rounded text-[12px] font-medium transition-colors ${
                        value === o ? "bg-white text-slate-900 shadow-sm" : "text-slate-500 hover:text-slate-900"
                    }`}
                >
                    {o}
                </button>
            ))}
        </div>
    );
}

export function ErrorState({ onRetry, isRefetching }: { onRetry: () => void; isRefetching: boolean }) {
    return (
        <div className="px-5 py-12 text-center">
            <div className="mx-auto mb-3 size-8 rounded-md bg-rose-50 text-rose-600 flex items-center justify-center">
                <AlertTriangleIcon className="w-4 h-4" />
            </div>
            <p className="text-[12.5px] text-slate-900 font-medium">Couldn't load analytics</p>
            <p className="text-[11.5px] text-slate-500 mt-1 max-w-[44ch] mx-auto leading-relaxed">
                The request failed. The backend may be down or returning an error.
            </p>
            <button
                type="button"
                onClick={onRetry}
                disabled={isRefetching}
                className="mt-4 h-7 px-2.5 rounded-md bg-sky-600 hover:bg-sky-700 text-white text-[12px] font-medium inline-flex items-center gap-1.5 transition-colors disabled:opacity-60"
            >
                {isRefetching ? <Loader2Icon className="w-3 h-3 animate-spin" /> : <RefreshCcwIcon className="w-3 h-3" />}
                Try again
            </button>
        </div>
    );
}
