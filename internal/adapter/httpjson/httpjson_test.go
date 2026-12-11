package httpjson

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
