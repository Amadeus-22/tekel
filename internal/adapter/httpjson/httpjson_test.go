package httpjson

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestGetDecodesAnyStatusAndSendsHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Accept") != "application/json" || r.Header.Get("X-Key") != "k" {
			t.Errorf("request %s %v", r.Method, r.Header)
		}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"msg":"slow down"}`))
	}))
	defer srv.Close()
	var out struct{ Msg string }
	code, err := Get(context.Background(), nil, srv.URL, map[string]string{"X-Key": "k"}, &out)
	if err != nil || code != http.StatusTooManyRequests || out.Msg != "slow down" {
		t.Fatalf("Get = %d, %v, %+v; want 429 decoded", code, err, out)
	}
}

func TestGetFailsOnABodyThatIsNotJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("<html>502</html>"))
	}))
	defer srv.Close()
	var out map[string]any
	_, err := Get(context.Background(), nil, srv.URL, nil, &out)
	if err == nil || !strings.Contains(err.Error(), "HTTP 502") {
		t.Fatalf("err = %v, want a decode error naming HTTP 502", err)
	}
}

// A nil client must not mean "wait forever": a server that accepts the
// connection and never answers would otherwise hang the caller.
func TestGetWithNilClientTimesOut(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)

	saved := defaultClient.Timeout
	defaultClient.Timeout = 50 * time.Millisecond
	defer func() { defaultClient.Timeout = saved }()

	done := make(chan error, 1)
	go func() {
		var out map[string]any
		_, err := Get(context.Background(), nil, srv.URL, nil, &out)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Get with a nil client returned no error from a server that never answers")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get with a nil client did not time out")
	}
}
