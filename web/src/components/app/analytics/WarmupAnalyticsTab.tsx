import { useMemo, type ReactNode } from "react";
import { Link } from "@tanstack/react-router";
import { ArrowUpRightIcon, Loader2Icon } from "lucide-react";
import { NoAccess } from "@/components/layout/NoAccess";
import { EmptyBlock, Page, PageBody, PageTopbar, SectionBar, StatStrip } from "@/components/layout/Page";
import { TrendStat } from "@/components/ui/TrendStat";
import { MultiTrend, type TrendSeries } from "@/components/ui/charts";
import { ErrorState, RangeTabs, type AnalyticsRange } from "@/components/app/analytics/AnalyticsTabs";
import AnalyticsShareButton from "@/components/app/analytics/AnalyticsShareButton";
import useBrowseState from "@/hooks/useBrowseState";
import { usePermission } from "@/hooks/usePermission";
import useUtcToday from "@/hooks/useUtcToday";
import { analyticsRange } from "@/lib/browse-accounts-analytics";
import { periodWindow } from "@/lib/campaignPeriod";
import { dailyPoints, utcDayRange } from "@/lib/trendPoints";
import useWarmupOverview from "@/lib/api/hooks/app/analytics/useWarmupOverview";
import useWarmupPlacement from "@/lib/api/hooks/app/analytics/useWarmupPlacement";
import { BAND, bandForRate, fmtPct, sampledShare, shareWithheld, totals, viewDays } from "@/components/app/placement/placement";

const RANGE_LABEL: Record<AnalyticsRange, string> = {
    "7d": "Last 7 days",
    "30d": "Last 30 days",
    "90d": "Last 90 days",
};

const num = (v: number | undefined) => (v ?? 0).toLocaleString();
const pct = (v: number | undefined) => (v == null ? "—" : `${v.toFixed(1)}%`);

// Workspace warmup history: totals, a daily series and a row per mailbox, all from one request.
export default function WarmupAnalyticsTab({ tabs }: { tabs: ReactNode }) {
    const canView = usePermission("VIEW_ANALYTICS");
    const [range, setRange] = useBrowseState<AnalyticsRange>("analytics.range", "7d", analyticsRange);
    const today = useUtcToday();
    const win = useMemo(() => periodWindow({ key: range }, today), [range, today]);
    const q = useWarmupOverview(win?.from, win?.to);
    const d = q.data;
    const s = d?.summary;
    const pending = q.isPending || q.isPlaceholderData;
    // Same read as the Deliverability page: classified receipts at the recipients, the share withheld below a small sample.
    const pl = useWarmupPlacement(undefined, win?.from ?? "", win?.to ?? "", !!win);
    const placement = useMemo(() => {
        const r = pl.data;
        if (!r) return null;
        const view = viewDays(r.daily, "all", r.rate.min_sample, r.rate.window_days);
        const t = totals(view);
        return { view, delivered: t.delivered, share: sampledShare(t.inboxRate, t.delivered) };
    }, [pl.data]);

    const days = useMemo(() => (win ? utcDayRange(win.from, win.to) : []), [win]);
    const points = useMemo(() => {
        const rows = d?.daily_stats;
        return {
            sent: dailyPoints(days, rows, (r) => r.emails_sent),
            replied: dailyPoints(days, rows, (r) => r.emails_replied),
            received: dailyPoints(days, rows, (r) => r.emails_received),
            rate: dailyPoints(days, rows, (r) => (r.emails_sent > 0 ? (r.emails_replied / r.emails_sent) * 100 : null), null),
        };
    }, [days, d?.daily_stats]);
    const placementPoints = useMemo(
        () => dailyPoints(days, placement?.view, (v) => (v.delivered > 0 ? ((v.inbox + v.tabs) / v.delivered) * 100 : null), null),
        [days, placement],
    );
    const trend = useMemo(() => {
        const rows = d?.daily_stats ?? [];
        const series: TrendSeries[] = [
            { key: "sent", label: "Sent", tone: "sky", values: rows.map((r) => r.emails_sent) },
            { key: "received", label: "Received", tone: "emerald", values: rows.map((r) => r.emails_received) },
            { key: "replied", label: "Replied", tone: "amber", values: rows.map((r) => r.emails_replied) },
        ];
        return { labels: rows.map((r) => r.date), series };
    }, [d?.daily_stats]);

    if (!canView) return <NoAccess feature="analytics" permissionLabel="View analytics" />;

    const mailboxes = d?.mailboxes ?? [];
    const shareData = {
        title: "Warmup",
        subtitle: RANGE_LABEL[range],
        metrics: [
            { label: "Sent", value: num(s?.total_sent), sub: "emails" },
            { label: "Replied", value: num(s?.total_replied) },
            { label: "Received", value: num(s?.total_received) },
            { label: "Reply rate", value: pct(s?.reply_rate) },
        ],
        daily: (d?.daily_stats ?? []).map((r) => ({ label: r.date, value: r.emails_sent })),
    };

    return (
        <Page>
            <PageTopbar eyebrow="Analytics" subtitle="Warmup across the workspace">
                {q.isPlaceholderData && q.isFetching && <Loader2Icon className="w-3.5 h-3.5 text-slate-400 animate-spin" aria-label="Updating" />}
                {tabs}
                <RangeTabs value={range} onChange={setRange} />
                <AnalyticsShareButton data={shareData} filename={`warmbly-warmup-${range}.png`} />
            </PageTopbar>

            <StatStrip cols={5}>
                <TrendStat
                    label="Sent"
                    value={num(s?.total_sent)}
                    unit={RANGE_LABEL[range].toLowerCase()}
                    points={d && !q.isPlaceholderData ? points.sent : undefined}
                    pending={pending}
                    kind="area"
                    tone="sky"
                    format={(v) => `${v.toLocaleString()} sent`}
                />
                <TrendStat
                    label="Replied"
                    value={num(s?.total_replied)}
                    unit="by partners"
                    points={d && !q.isPlaceholderData ? points.replied : undefined}
                    pending={pending}
                    kind="bars"
                    tone="slate"
                    format={(v) => `${v.toLocaleString()} ${v === 1 ? "reply" : "replies"}`}
                />
                <TrendStat
                    label="Received"
                    value={num(s?.total_received)}
                    unit="verified arrivals"
                    points={d && !q.isPlaceholderData ? points.received : undefined}
                    pending={pending}
                    tone="slate"
                    format={(v) => `${v.toLocaleString()} received`}
                />
                <TrendStat
                    label="Reply rate"
                    value={pct(s?.reply_rate)}
                    unit="of sent"
                    points={d && !q.isPlaceholderData ? points.rate : undefined}
                    pending={pending}
                    tone="slate"
                    format={(v) => `${v.toFixed(0)}% replied`}
                />
                <TrendStat
                    label="Inbox placement"
                    value={
                        <span className={placement?.share != null ? BAND[bandForRate(placement.share)].text : undefined}>
                            {placement?.share != null ? fmtPct(placement.share) : "—"}
                        </span>
                    }
                    unit={pl.isError ? "couldn't load" : placement && placement.share == null ? shareWithheld(placement.delivered) : "not in spam"}
                    points={pl.data && !pl.isPlaceholderData ? placementPoints : undefined}
                    pending={pl.isPending || pl.isPlaceholderData}
                    tone="emerald"
                    format={(v) => `${v.toFixed(0)}% not in spam`}
                    last
                />
            </StatStrip>

            {q.isError ? (
                <PageBody>
                    <ErrorState onRetry={() => q.refetch()} isRefetching={q.isFetching} />
                </PageBody>
            ) : (
                <>
                    <SectionBar label="Daily warmup" />
                    <div className="px-5 py-4">
                        {q.isPending ? (
                            <div className="h-[280px] rounded-md bg-slate-50 animate-pulse" />
                        ) : (
                            <MultiTrend
                                labels={trend.labels}
                                series={trend.series}
                                range={win}
                                volumeKey="sent"
                                height={280}
                                emptyLabel="No warmup activity in this window"
                            />
                        )}
                    </div>

                    <SectionBar label="Mailboxes">
                        <Link
                            to="/app/emails"
                            className="inline-flex items-center gap-1 text-[11px] text-slate-500 hover:text-slate-900 transition-colors"
                        >
                            All mailboxes
                            <ArrowUpRightIcon className="w-3 h-3" />
                        </Link>
                    </SectionBar>
                    <PageBody>
                        {q.isPending ? (
                            <div className="divide-y divide-slate-200/60">
                                {Array.from({ length: 4 }).map((_, i) => (
                                    <div key={i} className="h-10 px-5 flex items-center gap-3">
                                        <div className="h-3 w-48 bg-slate-100 rounded animate-pulse" />
                                        <div className="ml-auto h-3 w-24 bg-slate-100 rounded animate-pulse" />
                                    </div>
                                ))}
                            </div>
                        ) : mailboxes.length === 0 ? (
                            <EmptyBlock
                                title="No warmup activity in this window"
                                body="Warmup history appears here once mailboxes have warmed up in the selected range. Try a longer range."
                            />
                        ) : (
                            <div className="divide-y divide-slate-200/60">
                                <div className="hidden md:grid grid-cols-[minmax(0,1fr)_repeat(5,84px)] h-8 px-5 items-center text-[10px] uppercase tracking-[0.14em] text-slate-400">
                                    <span>Mailbox</span>
                                    <span className="text-right">Sent</span>
                                    <span className="text-right">Replied</span>
                                    <span className="text-right">Received</span>
                                    <span className="text-right">Reply rate</span>
                                    <span className="text-right">Days</span>
                                </div>
                                {mailboxes.map((m) => (
                                    <div
                                        key={m.email_account_id}
                                        className="min-h-10 px-5 py-2 flex items-center gap-3 md:grid md:grid-cols-[minmax(0,1fr)_repeat(5,84px)]"
                                    >
                                        <span className="text-[12.5px] text-slate-900 truncate">{m.email}</span>
                                        <span className="ml-auto md:ml-0 md:text-right font-mono text-[11.5px] text-slate-700 tabular-nums">
                                            {num(m.emails_sent)}
                                            <span className="md:hidden text-slate-400"> sent</span>
                                        </span>
                                        <span className="hidden md:block text-right font-mono text-[11.5px] text-slate-500 tabular-nums">{num(m.emails_replied)}</span>
                                        <span className="hidden md:block text-right font-mono text-[11.5px] text-slate-500 tabular-nums">{num(m.emails_received)}</span>
                                        <span className="hidden md:block text-right font-mono text-[11.5px] text-slate-500 tabular-nums">{m.emails_sent > 0 ? pct(m.reply_rate) : "—"}</span>
                                        <span className="hidden md:block text-right font-mono text-[11.5px] text-slate-500 tabular-nums">{m.days_active}</span>
                                    </div>
                                ))}
                            </div>
                        )}
                    </PageBody>
                </>
            )}
        </Page>
    );
}
