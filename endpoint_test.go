package sdk

import (
	"reflect"
	"runtime/debug"
	"testing"
)

func TestClientEndpoints(t *testing.T) {
	t.Setenv("PITON_URL", "https://unexpected.example")
	hosted := NewClient(" ptn_test ")
	if hosted.baseURL != "https://pitonflow.com" || hosted.apiKey != "ptn_test" {
		t.Fatal("unexpected hosted configuration")
	}
	local := NewClientAt("http://localhost:8080/proxy/api/v1/", "key")
	if local.baseURL != "http://localhost:8080/proxy" || local.apiKey != "key" {
		t.Fatal("explicit endpoint lost its prefix")
	}
}

func TestSDKVersion(t *testing.T) {
	path := reflect.TypeOf(Client{}).PkgPath()
	for _, tc := range []struct {
		name string
		dep  debug.Module
		want string
	}{
		{"release", debug.Module{Path: path, Version: "v1.2.3"}, "1.2.3"},
		{"commit", debug.Module{Path: path, Version: "v0.0.0-20260101000000-abcdef123456"}, "0.0.0-20260101000000-abcdef123456"},
		{"local", debug.Module{Path: path, Version: "v1.2.3", Replace: &debug.Module{Path: "../local"}}, "0.0.0-dev"},
		{"replacement", debug.Module{Path: path, Version: "v1.2.3", Replace: &debug.Module{Path: "example.org/fork", Version: "v1.2.4"}}, "1.2.4"},
		{"unrelated", debug.Module{Path: "example.org/other", Version: "v1.0.0"}, "0.0.0-dev"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sdkVersion(&debug.BuildInfo{Deps: []*debug.Module{&tc.dep}}); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
