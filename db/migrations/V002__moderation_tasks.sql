CREATE TABLE moderation_results (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    item_id integer REFERENCES advertisements (id) ON DELETE SET NULL,
    status text NOT NULL DEFAULT 'pending',
    is_violation boolean,
    error_message text,
    created_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz,
    CHECK (
        (status = 'pending' AND is_violation IS NULL AND error_message IS NULL AND processed_at IS NULL)
        OR (status = 'completed' AND is_violation IS NOT NULL AND error_message IS NULL AND processed_at IS NOT NULL)
        OR (status = 'failed' AND is_violation IS NULL AND error_message IS NOT NULL AND processed_at IS NOT NULL)
    )
);

CREATE TABLE outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    topic text NOT NULL,
    key text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX moderation_results_item_idx ON moderation_results (item_id);
CREATE INDEX moderation_results_pending_idx ON moderation_results (created_at) WHERE status = 'pending';
CREATE INDEX moderation_results_failed_idx ON moderation_results (processed_at) WHERE status = 'failed';
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_unpublished_key_idx ON outbox (topic, key, id) WHERE published_at IS NULL;
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;
CREATE INDEX processed_events_processed_at_idx ON processed_events (processed_at);
