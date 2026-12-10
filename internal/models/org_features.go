package models

// OrgFeatureKeys are the dashboard tabs a workspace can hide, in sidebar order.
var OrgFeatureKeys = []string{"leads", "forms", "reports", "deliverability", "placement", "crm", "integrations", "automations"}

// IsOrgFeatureKey reports whether key names a tab that can be hidden.
func IsOrgFeatureKey(key string) bool {
	for _, k := range OrgFeatureKeys {
		if k == key {
			return true
		}
	}
	return false
}

// SetOrgFeatureRequest switches one dashboard tab on or off.
type SetOrgFeatureRequest struct {
	Key     string `json:"key" binding:"required"`
	Enabled *bool  `json:"enabled" binding:"required"`
}
