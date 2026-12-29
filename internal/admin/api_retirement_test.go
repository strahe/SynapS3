package admin

import (
	"testing"

	"github.com/strahe/synaps3/internal/model"
)

func TestRetirementPaymentErrorKeepsDiagnosticsOutOfTaskView(t *testing.T) {
	const diagnostic = "service termination blocked (payment_debt): outstanding amount 1000000000000000000"
	row := &model.Task{
		Type: model.TaskTypeStorageDataSetRetire, Status: model.TaskStatusFailed,
		FailureReason: new("termination_blocked"), LastError: new(diagnostic),
	}
	item := new(Server).taskItem(row, nil)
	if item.LastError == nil || *item.LastError != "Could not end the service. Settle the outstanding storage charges before retrying." {
		t.Fatalf("retirement payment failure = %#v", item)
	}
	if row.LastError == nil || *row.LastError != diagnostic {
		t.Fatal("task view changed the recorded payment error")
	}
}
