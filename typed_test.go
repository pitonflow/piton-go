package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type common struct {
	Owner string `json:"owner"`
}

type source struct {
	URL string `json:"url"`
}

type brief struct {
	common
	Topic   string            `json:"topic" description:"What to research"`
	Pages   uint              `json:"pages,omitempty" default:"private-default"`
	Due     *time.Time        `json:"due"`
	Sources []source          `json:"sources,omitempty"`
	Labels  map[string]string `json:"labels,omitzero"`
	Extra   any               `json:"extra,omitempty"`
	Skipped func()            `json:"-"`
	NoTag   bool
}

type tree struct{ Children []tree }
type selfEmbedded struct{ *selfEmbedded }

func TestInputSchema(t *testing.T) {
	schema, err := inputSchemaOf[brief]()
	require.NoError(t, err)
	got, err := json.Marshal(schema)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"type": "object", "title": "brief", "additionalProperties": false,
		"required": ["topic", "NoTag", "owner"],
		"properties": {
			"owner": {"type": "string"},
			"topic": {"type": "string", "description": "What to research"},
			"pages": {"type": "integer", "minimum": 0},
			"due": {"type": ["string", "null"], "format": "date-time"},
			"sources": {"type": ["array", "null"], "items": {
				"type": "object", "title": "source", "additionalProperties": false,
				"required": ["url"], "properties": {"url": {"type": "string"}}
			}},
			"labels": {"type": ["object", "null"], "additionalProperties": {"type": "string"}},
			"extra": {},
			"NoTag": {"type": "boolean"}
		}
	}`, string(got))
}

func TestInputSchemaExplainsWhatItCannotUse(t *testing.T) {
	_, err := inputSchemaOf[tree]()
	require.ErrorContains(t, err, "tree.Children[]: sdk.tree contains itself")
	_, err = inputSchemaOf[selfEmbedded]()
	require.ErrorContains(t, err, "contains itself")
	_, err = inputSchemaOf[struct{ C chan int }]()
	require.ErrorContains(t, err, ".C: chan int is not supported")
	_, err = inputSchemaOf[string]()
	require.ErrorContains(t, err, "want a struct")
	_, err = inputSchemaOf[time.Time]()
	require.ErrorContains(t, err, "want a struct")
}

func inputSchemaOf[T any]() (map[string]any, error) {
	return inputSchema(Typed[T](nil).input)
}

func TestTypedDecodesTheInput(t *testing.T) {
	var got brief
	run := Typed(func(_ context.Context, in brief, _ *StepContext) (any, error) {
		got = in
		return in.Topic, nil
	}).run
	input := func(change map[string]any) map[string]any {
		in := map[string]any{"owner": "dana", "topic": "x", "NoTag": true}
		for k, v := range change {
			in[k] = v
		}
		return in
	}
	out, err := run(context.Background(), &StepContext{Input: input(map[string]any{"pages": 3.0, "unknown": 1})})
	require.NoError(t, err)
	assert.Equal(t, "x", out)
	assert.Equal(t, brief{common: common{Owner: "dana"}, Topic: "x", Pages: 3, NoTag: true}, got)

	for problem, in := range map[string]map[string]any{
		"owner: missing":                     {"topic": "x", "NoTag": true},
		"sources[0].url: missing":            input(map[string]any{"sources": []any{map[string]any{}}}),
		"pages: expected uint, got string":   input(map[string]any{"pages": "secret"}),
		"a field has text in the wrong form": input(map[string]any{"due": "secret"}),
	} {
		_, err := run(context.Background(), &StepContext{Input: in})
		require.ErrorContains(t, err, problem)
		assert.NotContains(t, err.Error(), "secret")
		var nonRetryable nonRetryableError
		assert.ErrorAs(t, err, &nonRetryable)
	}
}

func TestTypedWorkflow(t *testing.T) {
	var bodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		bodies = append(bodies, body)
		_, _ = w.Write([]byte(`{"code":0,"message":"ok","ttl":1,"data":{"id":"w","activated":true}}`))
	}))
	defer srv.Close()
	ctx, client := context.Background(), NewTestClient(srv.URL, "key")
	takes := func(activity any) Step { return Step{Name: "s", Activity: activity, Description: "Do it"} }
	typed := Typed(func(context.Context, source, *StepContext) (any, error) { return nil, nil })

	plain := func(context.Context, *StepContext) (any, error) { return nil, nil }
	require.NoError(t, client.RegisterWorkflow(ctx, Workflow{
		Type: "flow", Description: "Fetch a page",
		Steps: []Step{takes(typed), {Name: "raw", Activity: plain}, {Name: "named", Activity: ActivityFunc(plain)}},
	}))
	assert.Equal(t, "Fetch a page", bodies[0]["description"])
	assert.Equal(t, "source", bodies[0]["input_schema"].(map[string]any)["title"])
	assert.Equal(t, "Do it", bodies[0]["steps"].([]any)[0].(map[string]any)["description"])

	// A wrong input is refused before it is sent.
	for _, wrong := range []any{nil, map[string]any{"url": 1}, map[string]any{"url": "u", "typo": 1}, common{Owner: "x"}} {
		_, _, err := client.StartWorkflow(ctx, "flow", "k", wrong)
		var inputErr *InputError
		require.ErrorAs(t, err, &inputErr, "%v", wrong)
	}
	require.Len(t, bodies, 1)
	_, _, err := client.StartWorkflow(ctx, "flow", "k", source{URL: "u"})
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"url": "u"}, bodies[1]["input"])
	_, _, err = client.StartWorkflow(ctx, "elsewhere", "k", map[string]any{"anything": 1})
	require.NoError(t, err)
	_, _, err = client.StartWorkflow(ctx, "elsewhere", "k", "text")
	require.ErrorContains(t, err, "want a struct or a map")

	for want, activity := range map[string]any{
		"missing Activity func": nil,
		"or sdk.Typed(...)":     func(context.Context, source, *StepContext) (any, error) { return nil, nil },
		"takes sdk.common":      Typed(func(context.Context, common, *StepContext) (any, error) { return nil, nil }),
	} {
		err := client.RegisterWorkflow(ctx, Workflow{Type: "flow", Steps: []Step{takes(typed), {Name: "b", Activity: activity}}})
		require.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), want), err.Error())
	}
	require.False(t, errors.Is(err, context.Canceled))
}
