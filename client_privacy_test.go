package sdk

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

func TestClientFormattingRedactsCredentials(t *testing.T) {
	client := NewTestClient("https://private-host.invalid/private-path", "private-key")
	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
		if text := fmt.Sprintf(format, client); strings.Contains(text, "private-") || !strings.Contains(text, "piton.Client") {
			t.Errorf("%s did not use the safe client representation", format)
		}
	}
	// fmt bypasses String and GoString for unexported fields.
	holder := struct{ client *Client }{client}
	if strings.Contains(fmt.Sprintf("%#v", holder), "private-") {
		t.Error("nested client exposed credentials")
	}
	var buf bytes.Buffer
	for _, handler := range []slog.Handler{slog.NewTextHandler(&buf, nil), slog.NewJSONHandler(&buf, nil)} {
		buf.Reset()
		slog.New(handler).Info("started", "client", client)
		if strings.Contains(buf.String(), "private-") || !strings.Contains(buf.String(), "piton.Client") {
			t.Errorf("%T did not use the safe client representation", handler)
		}
	}
}
