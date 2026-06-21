-- Ravion V2 — Strategy Control Plane
-- Replaces dev_registry.yaml + dynamic_registry.yaml
-- WAL level=logical (set in docker-compose) enables change streaming

-- ============================================================
-- STRATEGIES — Registry of all strategies
-- ============================================================
CREATE TABLE IF NOT EXISTS strategies (
    id              TEXT PRIMARY KEY,
    display_name    TEXT NOT NULL,
    class_path      TEXT NOT NULL,          -- maps via _class_path_to_type() in strategy-host
    mode            TEXT NOT NULL           -- SIM, LIVE, REPLAY
                    CHECK (mode IN ('SIM', 'LIVE', 'REPLAY')),
    config          JSONB NOT NULL,
    enabled         BOOLEAN DEFAULT false,
    created_at      TIMESTAMPTZ DEFAULT now(),
    updated_at      TIMESTAMPTZ DEFAULT now()
);

-- ============================================================
-- STRATEGY EVENTS — Full audit trail
-- ============================================================
CREATE TABLE IF NOT EXISTS strategy_events (
    id              BIGSERIAL PRIMARY KEY,
    strategy_id     TEXT REFERENCES strategies(id) ON DELETE CASCADE ON UPDATE CASCADE,
    event_type      TEXT NOT NULL,          -- ENABLED, DISABLED, MODE_CHANGED, CONFIG_CHANGED
    metadata        JSONB DEFAULT '{}',
    ts              TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_strategy_events_strategy_id ON strategy_events(strategy_id);
CREATE INDEX IF NOT EXISTS idx_strategy_events_ts ON strategy_events(ts DESC);

-- ============================================================
-- STRATEGY CONFIG HISTORY — Every config change stored
-- ============================================================
CREATE TABLE IF NOT EXISTS strategy_config_history (
    id              BIGSERIAL PRIMARY KEY,
    strategy_id     TEXT REFERENCES strategies(id) ON DELETE CASCADE ON UPDATE CASCADE,
    old_config      JSONB,
    new_config      JSONB,
    changed_by      TEXT DEFAULT 'system',
    ts              TIMESTAMPTZ DEFAULT now()
);

-- ============================================================
-- Auto-update updated_at on strategies table
-- ============================================================
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS strategies_updated_at ON strategies;
CREATE TRIGGER strategies_updated_at
    BEFORE UPDATE ON strategies
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

-- ============================================================
-- Auto-log config changes to history
-- ============================================================
CREATE OR REPLACE FUNCTION log_config_change()
RETURNS TRIGGER AS $$
BEGIN
    IF OLD.config IS DISTINCT FROM NEW.config THEN
        INSERT INTO strategy_config_history (strategy_id, old_config, new_config)
        VALUES (NEW.id, OLD.config, NEW.config);

        INSERT INTO strategy_events (strategy_id, event_type, metadata)
        VALUES (NEW.id, 'CONFIG_CHANGED', jsonb_build_object('changed_fields',
            (SELECT jsonb_object_agg(key, value)
             FROM jsonb_each(NEW.config)
             WHERE NEW.config->key IS DISTINCT FROM OLD.config->key)
        ));
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS strategies_config_history ON strategies;
CREATE TRIGGER strategies_config_history
    AFTER UPDATE ON strategies
    FOR EACH ROW EXECUTE FUNCTION log_config_change();

-- ============================================================
-- LIVE NOTIFY — strategy-host listens on this channel and hot-reloads
-- runners in-place whenever a strategy row changes (enable/disable/mode).
-- No container restart needed.
-- ============================================================
CREATE OR REPLACE FUNCTION notify_strategy_changed()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify('ravion_strategy_changed',
        CASE WHEN TG_OP = 'DELETE' THEN OLD.id ELSE NEW.id END);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS strategies_notify ON strategies;
CREATE TRIGGER strategies_notify
    AFTER INSERT OR UPDATE OR DELETE ON strategies
    FOR EACH ROW EXECUTE FUNCTION notify_strategy_changed();

-- ============================================================
-- SEED — Three canonical strategies, IDs match brain file names.
--
-- ID naming rule: matches the key returned by _class_path_to_type()
-- in strategy-host/main.py so there is exactly one source of truth.
--
-- class_path naming rule: must contain the brain keyword so that
-- _class_path_to_type() resolves correctly:
--   "cvd"      → cvd_buy brain
--   "z_matrix" → z_matrix brain
--   "ams"      → ams brain
--
-- All ship disabled (enabled=false). Enable via the dashboard.
-- Changes take effect immediately — no restart required.
-- ============================================================
INSERT INTO strategies (id, display_name, class_path, mode, config, enabled)
VALUES
(
    'cvd_buy',
    'CVD Breakout',
    'brains.cvd_buy.CvdBuy',
    'SIM',
    '{
        "symbol":   "NIFTY",
        "lot_size": 75,
        "entry": {
            "angle_threshold":  0.25,
            "cvd_force_min":    500000,
            "conviction_min":   0.70
        },
        "exit": {
            "hard_stop_pct":  0.30,
            "target_pct":     0.50,
            "time_stop_bars": 3
        }
    }',
    false
),
(
    'z_matrix',
    'Z-Matrix',
    'brains.z_matrix.ZMatrix',
    'SIM',
    '{
        "symbol":   "NIFTY",
        "lot_size": 75,
        "entry": {
            "zscore_threshold": 2.0,
            "conviction_min":   0.75
        },
        "exit": {
            "hard_stop_pct":  0.30,
            "target_pct":     0.50,
            "time_stop_bars": 4
        }
    }',
    false
),
(
    'ams',
    'Adaptive Mass Sniper',
    'brains.ams.AdaptiveMassSniper',
    'SIM',
    '{
        "symbol":              "NIFTY",
        "lot_size":            75,
        "mass_threshold":      0.60,
        "max_trades_per_day":  3,
        "daily_loss_limit_inr": 5000,
        "entry": {
            "armed_bars_min": 2
        },
        "exit": {
            "hard_stop_pct":  0.35,
            "target_pct":     0.55,
            "time_stop_bars": 5
        }
    }',
    false
)
ON CONFLICT (id) DO UPDATE SET
    display_name = EXCLUDED.display_name,
    class_path   = EXCLUDED.class_path;
-- NOTE: ON CONFLICT does NOT overwrite mode/config/enabled so existing
-- operator settings survive container recreations.
