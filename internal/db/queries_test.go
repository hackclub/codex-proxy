package db

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/hackclub/codex-proxy/internal/secretbox"
)

// Needs a throwaway postgres: it wipes the tokens table.
func limitStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := Connect(ctx, url, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE tokens, account_unsupported_models CASCADE`); err != nil {
		t.Fatal(err)
	}
	box, err := secretbox.New("this-is-a-test-secret-with-more-than-32-characters")
	if err != nil {
		t.Fatal(err)
	}
	return NewStore(pool, box), ctx
}

func limitedToken(t *testing.T, store *Store, ctx context.Context, label, account string, lastUsedAgo time.Duration) string {
	t.Helper()
	summary, err := store.UpsertToken(ctx, Token{
		Label: label, AccountID: account, AccessToken: "access", RefreshToken: "refresh",
		AccessTokenExpiresAt: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `
		UPDATE tokens SET limited_until = now() + interval '5 days', limit_reason = 'usage_limit_reached',
			last_used_at = now() - make_interval(secs => $2)
		WHERE id = $1
	`, summary.ID, lastUsedAgo.Seconds()); err != nil {
		t.Fatal(err)
	}
	return summary.ID
}

func TestSelectTokenRechecksLimitedAccountEveryFiveMinutes(t *testing.T) {
	store, ctx := limitStore(t)
	id := limitedToken(t, store, ctx, "stale", "account", 6*time.Minute)

	token, err := store.SelectToken(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if token.ID != id {
		t.Fatalf("selected %q, want %q", token.ID, id)
	}

	_, err = store.SelectToken(ctx, "")
	var unavailable *NoAvailableTokensError
	if !errors.As(err, &unavailable) || unavailable.RetryAt == nil {
		t.Fatalf("second select within the window: err = %v", err)
	}
}

func TestSelectTokenRechecksOneTokenPerAccount(t *testing.T) {
	store, ctx := limitStore(t)
	limitedToken(t, store, ctx, "stale", "account", 6*time.Minute)
	limitedToken(t, store, ctx, "recent", "account", time.Minute)

	if token, err := store.SelectToken(ctx, ""); !errors.Is(err, ErrNoAvailableTokens) {
		t.Fatalf("selected %q, err = %v", token.Label, err)
	}
}

func TestSelectTokenWaitsOutTemporaryRateLimit(t *testing.T) {
	store, ctx := limitStore(t)
	id := limitedToken(t, store, ctx, "throttled", "account", time.Hour)
	if _, err := store.pool.Exec(ctx, `UPDATE tokens SET limit_reason = 'rate_limited' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}

	if token, err := store.SelectToken(ctx, ""); !errors.Is(err, ErrNoAvailableTokens) {
		t.Fatalf("selected %q, err = %v", token.Label, err)
	}
}

func TestGetTokenReturnsLimitedToken(t *testing.T) {
	store, ctx := limitStore(t)
	id := limitedToken(t, store, ctx, "limited", "account", time.Minute)

	if _, err := store.GetToken(ctx, id); err != nil {
		t.Fatal(err)
	}
}

func TestUpdateTokenQuotaClearLimit(t *testing.T) {
	store, ctx := limitStore(t)
	id := limitedToken(t, store, ctx, "one", "account", time.Minute)
	limitedToken(t, store, ctx, "two", "account", time.Minute)

	limits := func() int {
		var count int
		if err := store.pool.QueryRow(ctx, `SELECT count(limited_until) + count(limit_reason) FROM tokens`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}

	if err := store.UpdateTokenQuota(ctx, id, TokenQuota{}); err != nil {
		t.Fatal(err)
	}
	if got := limits(); got != 4 {
		t.Fatalf("usage without ClearLimit left %d limit columns, want 4", got)
	}

	if err := store.UpdateTokenQuota(ctx, id, TokenQuota{ClearLimit: true}); err != nil {
		t.Fatal(err)
	}
	if got := limits(); got != 0 {
		t.Fatalf("ClearLimit left %d limit columns across the account, want 0", got)
	}
}

func freshToken(t *testing.T, store *Store, ctx context.Context, label, account, plan string) string {
	t.Helper()
	summary, err := store.UpsertToken(ctx, Token{
		Label: label, AccountID: account, AccessToken: "access", RefreshToken: "refresh",
		AccessTokenExpiresAt: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `UPDATE tokens SET plan_type = $2 WHERE id = $1`, summary.ID, plan); err != nil {
		t.Fatal(err)
	}
	return summary.ID
}

func TestSelectTokenSkipsAccountWithoutModel(t *testing.T) {
	store, ctx := limitStore(t)
	free := freshToken(t, store, ctx, "free", "free-account", "free")
	plus := freshToken(t, store, ctx, "plus", "plus-account", "plus")
	if err := store.MarkModelUnsupported(ctx, free, "gpt-5.6-sol"); err != nil {
		t.Fatal(err)
	}

	for range 3 {
		token, err := store.SelectToken(ctx, "gpt-5.6-sol")
		if err != nil {
			t.Fatal(err)
		}
		if token.ID != plus {
			t.Fatalf("selected %q for sol, want the plus token", token.Label)
		}
	}

	seen := map[string]bool{}
	for range 2 {
		token, err := store.SelectToken(ctx, "gpt-5.6-terra")
		if err != nil {
			t.Fatal(err)
		}
		seen[token.ID] = true
	}
	if !seen[free] || !seen[plus] {
		t.Fatalf("terra should still rotate through both tokens, saw %v", seen)
	}
}

func TestSelectTokenReportsModelUnsupportedEverywhere(t *testing.T) {
	store, ctx := limitStore(t)
	id := freshToken(t, store, ctx, "free", "free-account", "free")
	if err := store.MarkModelUnsupported(ctx, id, "gpt-5.6-sol"); err != nil {
		t.Fatal(err)
	}

	_, err := store.SelectToken(ctx, "gpt-5.6-sol")
	var unsupported *ModelUnsupportedError
	if !errors.As(err, &unsupported) || unsupported.Model != "gpt-5.6-sol" {
		t.Fatalf("err = %v", err)
	}
	if !errors.Is(err, ErrNoAvailableTokens) {
		t.Fatalf("ModelUnsupportedError should unwrap to ErrNoAvailableTokens")
	}
}

func TestSelectTokenWaitsForLimitedAccountThatHasModel(t *testing.T) {
	store, ctx := limitStore(t)
	free := freshToken(t, store, ctx, "free", "free-account", "free")
	if err := store.MarkModelUnsupported(ctx, free, "gpt-5.6-sol"); err != nil {
		t.Fatal(err)
	}
	limitedToken(t, store, ctx, "plus", "plus-account", time.Minute)

	_, err := store.SelectToken(ctx, "gpt-5.6-sol")
	var unavailable *NoAvailableTokensError
	if !errors.As(err, &unavailable) || unavailable.RetryAt == nil {
		t.Fatalf("err = %v, want a usage limit with RetryAt", err)
	}
}

func TestSelectTokenRetriesModelAfterPlanChange(t *testing.T) {
	store, ctx := limitStore(t)
	id := freshToken(t, store, ctx, "upgraded", "account", "free")
	if err := store.MarkModelUnsupported(ctx, id, "gpt-5.6-sol"); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateTokenQuota(ctx, id, TokenQuota{PlanType: "plus"}); err != nil {
		t.Fatal(err)
	}

	if token, err := store.SelectToken(ctx, "gpt-5.6-sol"); err != nil || token.ID != id {
		t.Fatalf("selected %q, err = %v", token.Label, err)
	}
}

func TestSelectTokenRetriesModelAfterAnHour(t *testing.T) {
	store, ctx := limitStore(t)
	id := freshToken(t, store, ctx, "free", "account", "free")
	if err := store.MarkModelUnsupported(ctx, id, "gpt-5.6-sol"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `UPDATE account_unsupported_models SET detected_at = now() - interval '61 minutes'`); err != nil {
		t.Fatal(err)
	}

	if token, err := store.SelectToken(ctx, "gpt-5.6-sol"); err != nil || token.ID != id {
		t.Fatalf("selected %q, err = %v", token.Label, err)
	}

	if err := store.MarkModelUnsupported(ctx, id, "gpt-5.6-sol"); err != nil {
		t.Fatal(err)
	}
	var unsupported *ModelUnsupportedError
	if _, err := store.SelectToken(ctx, "gpt-5.6-sol"); !errors.As(err, &unsupported) {
		t.Fatalf("re-marking should refresh the hour, err = %v", err)
	}
}

// A second token on the same account starts with no plan_type. It must not
// undo the first token's refusal, or the two would take turns failing.
func TestSelectTokenSkipsSiblingTokenWithUnknownPlan(t *testing.T) {
	store, ctx := limitStore(t)
	known := freshToken(t, store, ctx, "known", "free-account", "free")
	unknown := freshToken(t, store, ctx, "unknown", "free-account", "")
	if _, err := store.pool.Exec(ctx, `UPDATE tokens SET plan_type = NULL WHERE id = $1`, unknown); err != nil {
		t.Fatal(err)
	}
	plus := freshToken(t, store, ctx, "plus", "plus-account", "plus")

	for _, id := range []string{known, unknown} {
		if err := store.MarkModelUnsupported(ctx, id, "gpt-5.6-sol"); err != nil {
			t.Fatal(err)
		}
	}
	var plan *string
	if err := store.pool.QueryRow(ctx, `SELECT plan_type FROM account_unsupported_models`).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if plan == nil || *plan != "free" {
		t.Fatalf("stored plan_type = %v, want free kept", plan)
	}

	for range 4 {
		token, err := store.SelectToken(ctx, "gpt-5.6-sol")
		if err != nil {
			t.Fatal(err)
		}
		if token.ID != plus {
			t.Fatalf("selected %q for sol, want the plus token", token.Label)
		}
	}
}

func TestCleanupUnsupportedModelsDeletesOnlyExpired(t *testing.T) {
	store, ctx := limitStore(t)
	fresh := freshToken(t, store, ctx, "fresh", "fresh-account", "free")
	stale := freshToken(t, store, ctx, "stale", "stale-account", "free")
	for _, id := range []string{fresh, stale} {
		if err := store.MarkModelUnsupported(ctx, id, "gpt-5.6-sol"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.pool.Exec(ctx, `
		UPDATE account_unsupported_models SET detected_at = now() - interval '61 minutes'
		WHERE account_id = 'stale-account'
	`); err != nil {
		t.Fatal(err)
	}

	removed, err := store.CleanupUnsupportedModels(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var left string
	if err := store.pool.QueryRow(ctx, `SELECT string_agg(account_id, ',') FROM account_unsupported_models`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if removed != 1 || left != "fresh-account" {
		t.Fatalf("removed %d, left %q", removed, left)
	}
}
