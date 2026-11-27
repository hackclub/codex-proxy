package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hackclub/codex-proxy/internal/db"
)

type fakeTokenPool struct {
	tokens      []db.Token
	borrowed    int
	rateLimited []string
	used        []string
	retryAt     time.Time
	refreshed   map[string]string
	reauthed    []string
	authFailed  []string
	models      []string
	// marked maps a token ID to the model it was reported unsupported for.
	marked    map[string]string
	markError error
}

// Borrow hands out tokens in order, skipping ones marked for the model. Once
// they run out it reports a usage limit if retryAt is set, an unsupported
// model if every token is marked for it, and an empty pool otherwise.
func (p *fakeTokenPool) Borrow(_ context.Context, model string) (db.Token, error) {
	p.models = append(p.models, model)
	for p.borrowed < len(p.tokens) {
		token := p.tokens[p.borrowed]
		p.borrowed++
		if !p.isMarked(token.ID, model) {
			return token, nil
		}
	}
	if !p.retryAt.IsZero() {
		return db.Token{}, &db.NoAvailableTokensError{RetryAt: &p.retryAt}
	}
	if len(p.tokens) == 0 {
		return db.Token{}, &db.NoAvailableTokensError{}
	}
	for _, token := range p.tokens {
		if !p.isMarked(token.ID, model) {
			return db.Token{}, &db.NoAvailableTokensError{}
		}
	}
	return db.Token{}, &db.ModelUnsupportedError{Model: model}
}

func (p *fakeTokenPool) Reauthenticate(_ context.Context, token db.Token) (db.Token, error) {
	p.reauthed = append(p.reauthed, token.ID)
	access, ok := p.refreshed[token.ID]
	if !ok {
		return db.Token{}, errors.New("refresh failed")
	}
	token.AccessToken = access
	return token, nil
}

func (p *fakeTokenPool) ReportAuthFailure(_ context.Context, tokenID, _ string) {
	p.authFailed = append(p.authFailed, tokenID)
}

func (p *fakeTokenPool) ReportUnsupportedModel(_ context.Context, tokenID, model string) error {
	if p.markError != nil {
		return p.markError
	}
	if p.marked == nil {
		p.marked = map[string]string{}
	}
	p.marked[tokenID] = model
	return nil
}

func (p *fakeTokenPool) ReportUsage(_ context.Context, tokenID string, _ int, _ http.Header) error {
	p.used = append(p.used, tokenID)
	return nil
}

func (p *fakeTokenPool) ReportRateLimit(_ context.Context, tokenID string, _ http.Header, _ []byte) (time.Time, error) {
	p.rateLimited = append(p.rateLimited, tokenID)
	return p.retryAt, nil
}

func TestCallUpstreamFailsOverRateLimitedToken(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer exhausted" {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"type":"usage_limit_reached"}}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	pool := &fakeTokenPool{
		tokens: []db.Token{
			{ID: "one", AccessToken: "exhausted"},
			{ID: "two", AccessToken: "available"},
		},
		retryAt: time.Now().Add(time.Hour),
	}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	token, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if token.ID != "two" || response.StatusCode != http.StatusOK {
		t.Fatalf("token = %q, status = %d", token.ID, response.StatusCode)
	}
	if len(pool.rateLimited) != 1 || pool.rateLimited[0] != "one" {
		t.Fatalf("rate limited = %v", pool.rateLimited)
	}
	if len(pool.used) != 1 || pool.used[0] != "two" {
		t.Fatalf("used = %v", pool.used)
	}
}

func TestCallUpstreamReturnsLastRateLimitWhenPoolIsExhausted(t *testing.T) {
	body := `{"error":{"type":"usage_limit_reached"}}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(body))
	}))
	defer upstream.Close()

	pool := &fakeTokenPool{
		tokens:  []db.Token{{ID: "one", AccessToken: "exhausted"}},
		retryAt: time.Now().Add(time.Hour),
	}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	_, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	got, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusTooManyRequests || string(got) != body {
		t.Fatalf("status = %d, body = %q", response.StatusCode, got)
	}
	if response.Header.Get("Retry-After") == "" {
		t.Fatal("missing Retry-After")
	}
}

func authUpstream(valid string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+valid {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
}

func TestCallUpstreamRefreshesRejectedToken(t *testing.T) {
	upstream := authUpstream("fresh")
	defer upstream.Close()

	pool := &fakeTokenPool{
		tokens:    []db.Token{{ID: "one", AccessToken: "revoked"}},
		refreshed: map[string]string{"one": "fresh"},
	}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	token, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if token.ID != "one" || token.AccessToken != "fresh" || response.StatusCode != http.StatusOK {
		t.Fatalf("token = %+v, status = %d", token, response.StatusCode)
	}
	if len(pool.authFailed) != 0 {
		t.Fatalf("auth failed = %v", pool.authFailed)
	}
}

func TestCallUpstreamFailsOverWhenRefreshFails(t *testing.T) {
	upstream := authUpstream("good")
	defer upstream.Close()

	pool := &fakeTokenPool{
		tokens: []db.Token{
			{ID: "one", AccessToken: "revoked"},
			{ID: "two", AccessToken: "good"},
		},
	}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	token, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if token.ID != "two" || response.StatusCode != http.StatusOK {
		t.Fatalf("token = %q, status = %d", token.ID, response.StatusCode)
	}
	if len(pool.reauthed) != 1 || pool.reauthed[0] != "one" {
		t.Fatalf("reauthed = %v", pool.reauthed)
	}
}

func TestCallUpstreamStopsWhenPoolReturnsRejectedToken(t *testing.T) {
	upstream := authUpstream("never")
	defer upstream.Close()

	rejected := db.Token{ID: "one", AccessToken: "revoked"}
	pool := &fakeTokenPool{
		tokens:    []db.Token{rejected, rejected},
		refreshed: map[string]string{"one": "still-revoked"},
	}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	_, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{})
	if response != nil {
		response.Body.Close()
	}
	if !errors.Is(err, db.ErrNoAvailableTokens) {
		t.Fatalf("err = %v", err)
	}
	if len(pool.authFailed) != 1 || pool.authFailed[0] != "one" {
		t.Fatalf("auth failed = %v", pool.authFailed)
	}
}

const unsupportedModelBody = `{"detail":"The 'gpt-5.6-sol' model is not supported when using Codex with a ChatGPT account.","error":{"type":"invalid_request_error","code":"model_not_found","message":"The 'gpt-5.6-sol' model is not supported when using Codex with a ChatGPT account.","subreason":"model_not_in_accessible_catalog"}}`

// planUpstream answers 200 for "plus", 429 for "exhausted", and the given 400
// body for anything else. It counts the requests it gets.
func planUpstream(badRequest string) (*httptest.Server, *atomic.Int32) {
	calls := &atomic.Int32{}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.Header.Get("Authorization") {
		case "Bearer plus":
			w.WriteHeader(http.StatusOK)
		case "Bearer exhausted":
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"type":"usage_limit_reached"}}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(badRequest))
		}
	})), calls
}

func TestCallUpstreamFailsOverUnsupportedModel(t *testing.T) {
	upstream, _ := planUpstream(unsupportedModelBody)
	defer upstream.Close()

	pool := &fakeTokenPool{tokens: []db.Token{
		{ID: "one", AccessToken: "free"},
		{ID: "two", AccessToken: "plus"},
	}}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	token, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{Model: "gpt-5.6-sol"})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if token.ID != "two" || response.StatusCode != http.StatusOK {
		t.Fatalf("token = %q, status = %d", token.ID, response.StatusCode)
	}
	if len(pool.marked) != 1 || pool.marked["one"] != "gpt-5.6-sol" {
		t.Fatalf("marked = %v", pool.marked)
	}
	if len(pool.used) != 1 || pool.used[0] != "two" {
		t.Fatalf("used = %v", pool.used)
	}
	for _, model := range pool.models {
		if model != "gpt-5.6-sol" {
			t.Fatalf("borrowed for models %v", pool.models)
		}
	}
}

func TestCallUpstreamReturnsUnsupportedModelWhenNoTokenHasIt(t *testing.T) {
	upstream, _ := planUpstream(unsupportedModelBody)
	defer upstream.Close()

	pool := &fakeTokenPool{tokens: []db.Token{{ID: "one", AccessToken: "free"}}}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	token, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{Model: "gpt-5.6-sol"})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	got, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if token.ID != "one" || response.StatusCode != http.StatusBadRequest || string(got) != unsupportedModelBody {
		t.Fatalf("token = %q, status = %d, body = %q", token.ID, response.StatusCode, got)
	}
}

func TestCallUpstreamSkipsUpstreamForKnownUnsupportedModel(t *testing.T) {
	upstream, calls := planUpstream(unsupportedModelBody)
	defer upstream.Close()

	pool := &fakeTokenPool{
		tokens: []db.Token{{ID: "one", AccessToken: "free"}},
		marked: map[string]string{"one": "gpt-5.6-sol"},
	}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	_, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{Model: "gpt-5.6-sol"})
	if response != nil {
		response.Body.Close()
	}
	var unsupported *db.ModelUnsupportedError
	if !errors.As(err, &unsupported) || unsupported.Model != "gpt-5.6-sol" {
		t.Fatalf("err = %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("upstream got %d calls, want 0", calls.Load())
	}
}

func TestCallUpstreamPrefersRateLimitOverUnsupportedModel(t *testing.T) {
	upstream, _ := planUpstream(unsupportedModelBody)
	defer upstream.Close()

	pool := &fakeTokenPool{
		tokens: []db.Token{
			{ID: "one", AccessToken: "exhausted"},
			{ID: "two", AccessToken: "free"},
		},
		retryAt: time.Now().Add(time.Hour),
	}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	token, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{Model: "gpt-5.6-sol"})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if token.ID != "one" || response.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("token = %q, status = %d", token.ID, response.StatusCode)
	}
}

// The account that has the model was rate limited before this request, so
// only the pool knows; its retry time still beats the free account's 400.
func TestCallUpstreamPrefersKnownRateLimitOverUnsupportedModel(t *testing.T) {
	upstream, _ := planUpstream(unsupportedModelBody)
	defer upstream.Close()

	retryAt := time.Now().Add(time.Hour)
	pool := &fakeTokenPool{tokens: []db.Token{{ID: "one", AccessToken: "free"}}, retryAt: retryAt}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	_, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{Model: "gpt-5.6-sol"})
	if response != nil {
		response.Body.Close()
		t.Fatalf("got upstream status %d, want the pool's usage limit", response.StatusCode)
	}
	var unavailable *db.NoAvailableTokensError
	if !errors.As(err, &unavailable) || unavailable.RetryAt == nil || !unavailable.RetryAt.Equal(retryAt) {
		t.Fatalf("err = %v", err)
	}
	if pool.marked["one"] != "gpt-5.6-sol" {
		t.Fatalf("marked = %v", pool.marked)
	}
}

func TestCallUpstreamReturnsUnsupportedModelWhenMarkFails(t *testing.T) {
	upstream, calls := planUpstream(unsupportedModelBody)
	defer upstream.Close()

	pool := &fakeTokenPool{
		tokens: []db.Token{
			{ID: "one", AccessToken: "free"},
			{ID: "two", AccessToken: "plus"},
		},
		markError: errors.New("database down"),
	}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	token, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{Model: "gpt-5.6-sol"})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if token.ID != "one" || response.StatusCode != http.StatusBadRequest || calls.Load() != 1 {
		t.Fatalf("token = %q, status = %d, upstream calls = %d", token.ID, response.StatusCode, calls.Load())
	}
}

func TestCallUpstreamReturnsOtherBadRequestsWithoutFailover(t *testing.T) {
	body := `{"error":{"type":"invalid_request_error","code":"invalid_value","message":"bad input"}}`
	upstream, _ := planUpstream(body)
	defer upstream.Close()

	pool := &fakeTokenPool{tokens: []db.Token{
		{ID: "one", AccessToken: "free"},
		{ID: "two", AccessToken: "plus"},
	}}
	handler := NewHandler(nil, pool, nil, HandlerConfig{UpstreamURL: upstream.URL, HTTPClient: upstream.Client()})

	token, response, err := handler.callUpstream(context.Background(), []byte(`{}`), RequestMetadata{Model: "gpt-5.6-sol"})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	got, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if token.ID != "one" || response.StatusCode != http.StatusBadRequest || string(got) != body {
		t.Fatalf("token = %q, status = %d, body = %q", token.ID, response.StatusCode, got)
	}
	if len(pool.marked) != 0 || pool.borrowed != 1 {
		t.Fatalf("marked = %v, borrowed = %d", pool.marked, pool.borrowed)
	}
}

func TestWriteModelUnsupportedMatchesUpstreamCode(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeModelUnsupported(recorder, "gpt-5.6-sol")

	var body struct {
		Error struct {
			Type    string `json:"type"`
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != http.StatusBadRequest || body.Error.Type != "invalid_request_error" ||
		body.Error.Code != "model_not_found" || body.Error.Message == "" {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if !isModelUnsupported(recorder.Body.Bytes()) {
		t.Fatal("our own refusal should read as model_not_found too")
	}
}

func (p *fakeTokenPool) isMarked(tokenID, model string) bool {
	marked, ok := p.marked[tokenID]
	return ok && marked == model
}
