package sdk

import "testing"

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
