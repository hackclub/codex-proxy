-- Models upstream refused for an account because its plan doesn't include
-- them (HTTP 400 model_not_found). plan_type is the account's plan when that
-- happened, so a plan change makes the row stop counting.
CREATE TABLE account_unsupported_models (
    account_id TEXT NOT NULL,
    model TEXT NOT NULL,
    plan_type TEXT,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, model)
);
