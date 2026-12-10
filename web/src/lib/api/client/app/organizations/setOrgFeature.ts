import type Organization from "@/lib/api/models/app/organizations/Organization";
import Request from "../../Request";

export default async function setOrgFeature(data: { key: string; enabled: boolean }): Promise<Organization> {
    return await Request<Organization>({
        method: "PATCH",
        url: `/organization/current/features`,
        data,
        authorization: true,
    });
}
