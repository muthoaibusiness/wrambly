package jobs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/warmbly/warmbly/internal/app/instancesettings"
)

type fakeTableRetention struct {
	before map[string]time.Time
	fail   string
}

func (f *fakeTableRetention) record(table string, before time.Time) (int64, error) {
	f.before[table] = before
	if table == f.fail {
		return 0, errors.New("boom")
	}
	return 1, nil
}

func (f *fakeTableRetention) PruneCampaignLogs(_ context.Context, b time.Time) (int64, error) {
	return f.record("campaign_logs", b)
}
func (f *fakeTableRetention) PruneNotifications(_ context.Context, b time.Time) (int64, error) {
	return f.record("notifications", b)
}
func (f *fakeTableRetention) PruneWebhookDeliveries(_ context.Context, b time.Time) (int64, error) {
	return f.record("webhook_deliveries", b)
}
func (f *fakeTableRetention) PruneWorkerHealthSamples(_ context.Context, b time.Time) (int64, error) {
	return f.record("worker_health_samples", b)
}
func (f *fakeTableRetention) PruneDeliveredSendResultEffects(_ context.Context, b time.Time) (int64, error) {
	return f.record("send_result_effects", b)
}
func (f *fakeTableRetention) PruneWebhookEventClaims(_ context.Context, b time.Time) (int64, error) {
	return f.record("webhook_event_claims", b)
}
func (f *fakeTableRetention) PruneInstantFireRuns(_ context.Context, b time.Time) (int64, error) {
	return f.record("instant_fire_runs", b)
}

type fixedRetention instancesettings.Retention

func (r fixedRetention) RetentionWindows(context.Context) instancesettings.Retention {
	return instancesettings.Retention(r)
}

func TestTableRetentionReadsWindowsAndSurvivesAFailingTable(t *testing.T) {
	store := &fakeTableRetention{before: map[string]time.Time{}, fail: "notifications"}
	windows := instancesettings.DefaultRetention()
	windows.CampaignLogDays, windows.NotificationDays, windows.WebhookDeliveryDays = 10, 15, 20
	err := NewTableRetentionJob(store, fixedRetention(windows)).Run(context.Background())
	if err == nil {
		t.Fatal("a failing table was not reported")
	}
	if len(store.before) != 7 {
		t.Fatalf("pruned %d tables, want all seven despite the failure: %v", len(store.before), store.before)
	}
	for table, days := range map[string]int{
		"campaign_logs": 10, "webhook_deliveries": 20,
		"worker_health_samples": workerHealthSampleKeepDays, "send_result_effects": sendResultEffectKeepDays,
		"instant_fire_runs": instantFireRunKeepDays, "webhook_event_claims": webhookEventClaimKeepDays,
	} {
		age := time.Since(store.before[table])
		if want := time.Duration(days) * 24 * time.Hour; age < want-2*time.Hour || age > want+2*time.Hour {
			t.Errorf("%s pruned before %v ago, want %d days", table, age, days)
		}
	}
}

// An instance that never chose a feed window keeps its feeds; only bookkeeping is pruned.
// A webhook delivery is kept at least as long as the bus can replay the event behind it; 0 still keeps them all.
func TestTableRetentionNeverPrunesWebhookDeliveriesInsideTheReplayHorizon(t *testing.T) {
	for days, want := range map[int]int{0: 0, 1: 8, 7: 8, 8: 8, 30: 30} {
		store := &fakeTableRetention{before: map[string]time.Time{}}
		windows := instancesettings.DefaultRetention()
		windows.WebhookDeliveryDays = days
		if err := NewTableRetentionJob(store, fixedRetention(windows)).Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		got, pruned := store.before["webhook_deliveries"]
		if want == 0 {
			if pruned {
				t.Errorf("window %d pruned deliveries", days)
			}
			continue
		}
		if age := time.Since(got); age < time.Duration(want)*24*time.Hour-2*time.Hour || age > time.Duration(want)*24*time.Hour+2*time.Hour {
			t.Errorf("window %d pruned before %v ago, want %d days", days, age, want)
		}
	}
}

func TestTableRetentionKeepsFeedsByDefault(t *testing.T) {
	store := &fakeTableRetention{before: map[string]time.Time{}}
	if err := NewTableRetentionJob(store, fixedRetention(instancesettings.DefaultRetention())).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, feed := range []string{"campaign_logs", "notifications", "webhook_deliveries"} {
		if _, pruned := store.before[feed]; pruned {
			t.Errorf("%s was pruned with no window set", feed)
		}
	}
	if len(store.before) != 4 {
		t.Fatalf("pruned %v, want only the worker health samples, delivered effects, closed instant fires and old claims", store.before)
	}
}
