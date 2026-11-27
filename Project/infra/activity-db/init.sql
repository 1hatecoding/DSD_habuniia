CREATE TABLE IF NOT EXISTS activity_events (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(64) UNIQUE NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    assignment_id VARCHAR(64) NOT NULL,
    student_id VARCHAR(64) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    target_score INTEGER,
    achieved_score INTEGER,
    status VARCHAR(32) NOT NULL,
    payload_json TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_activity_events_student_id ON activity_events (student_id);
CREATE INDEX IF NOT EXISTS idx_activity_events_occurred_at ON activity_events (occurred_at DESC);

CREATE TABLE IF NOT EXISTS student_progress (
    student_id VARCHAR(64) PRIMARY KEY,
    total_assigned INTEGER NOT NULL DEFAULT 0,
    total_submitted INTEGER NOT NULL DEFAULT 0,
    total_graded INTEGER NOT NULL DEFAULT 0,
    completion_rate DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    average_score DOUBLE PRECISION,
    last_activity_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
