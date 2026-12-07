package e2e

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/strahe/synaps3/internal/testwait"
)

// WaitForNoLiveTasks waits until no task of the given types is pending or
// running, and fails at once on a live failed task of those types.
func WaitForNoLiveTasks(t testing.TB, ctx context.Context, admin *AdminClient, types ...string) {
	t.Helper()
	Eventually(t, ctx, testwait.Timeout, "no pending or running "+strings.Join(types, ", ")+" tasks", func(ctx context.Context) (string, bool, error) {
		var snapshot strings.Builder
		live := false
		for _, taskType := range types {
			var tasks TaskListResponse
			raw, err := admin.GetJSON(ctx, "/api/v1/tasks?scope=work&type="+url.QueryEscape(taskType)+"&limit=100", &tasks)
			snapshot.WriteString(raw)
			snapshot.WriteByte('\n')
			if err != nil {
				return snapshot.String(), false, err
			}
			for _, task := range tasks.Tasks {
				if task.Status == "failed" {
					t.Fatalf("%s task failed:\n%s", taskType, raw)
				}
			}
			live = live || len(tasks.Tasks) > 0
		}
		return snapshot.String(), !live, nil
	})
}
