// An active campaign whose own send switch is off sends nothing; say so, with the one click that fixes it.

import { PauseCircleIcon } from "lucide-react";
import toast from "react-hot-toast/headless";

import PermissionButton from "@/components/ui/PermissionButton";
import useUpdateCampaign from "@/lib/api/hooks/app/campaigns/useUpdateCampaign";
import type { AppError } from "@/lib/api/client/normalizeError";
import buildError from "@/lib/helper/buildError";

export default function SendingOffBanner({ campaignId, status, sendingEnabled }: { campaignId: string; status: string; sendingEnabled?: boolean }) {
    const update = useUpdateCampaign(campaignId);
    // Only an explicit false: a backend from before the switch omits it and sends regardless.
    if (status !== "active" || sendingEnabled !== false) return null;

    const turnOn = async () => {
        try {
            await update.mutateAsync({ sending_enabled: true });
            toast.success("Sending is on");
        } catch (e) {
            toast.error(buildError(e as AppError));
        }
    };

    return (
        <div className="mx-5 mb-3 rounded-md border border-amber-200 bg-amber-50/70 px-3.5 py-3 flex flex-col md:flex-row md:items-center gap-3">
            <span className="shrink-0 w-7 h-7 rounded-md bg-amber-100 text-amber-700 inline-flex items-center justify-center">
                <PauseCircleIcon className="w-4 h-4" />
            </span>
            <div className="min-w-0 flex-1">
                <p className="text-[12.5px] font-medium text-amber-900">Sending is off for this campaign</p>
                <p className="text-[11.5px] text-amber-800/80 leading-snug mt-0.5">
                    It is active, but no emails go out until you turn sending on. Nothing is lost while it is off.
                </p>
            </div>
            <PermissionButton
                permission="SEND_CAMPAIGNS"
                type="button"
                onClick={turnOn}
                disabled={update.isPending}
                className="shrink-0 h-7 px-2.5 rounded-md bg-amber-600 hover:bg-amber-700 text-white text-[12px] font-medium"
            >
                Turn sending on
            </PermissionButton>
        </div>
    );
}
