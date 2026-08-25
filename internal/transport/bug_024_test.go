package transport

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"telemetry/internal/model"
	"telemetry/internal/store"
)

func TestRecoveryDoesNotRunHandlerTwice(t *testing.T) {
	memory := store.NewMemory()
	calls := 0
	handler := recoverRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		memory.AppendFrame("panic-24", model.Frame{SensorID: "s24"})
		if calls == 1 {
			panic("decode panic")
		}
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil))
	frames := memory.SnapshotFrames("panic-24")
	if calls != 1 || len(frames) != 1 {
		t.Fatalf("recovery replayed handler: calls=%d frames=%d", calls, len(frames))
	}
}
