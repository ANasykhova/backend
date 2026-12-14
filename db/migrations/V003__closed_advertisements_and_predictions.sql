ALTER TABLE advertisements ADD COLUMN is_closed boolean NOT NULL DEFAULT false;

CREATE TABLE prediction_results (
    item_id integer PRIMARY KEY REFERENCES advertisements (id) ON DELETE CASCADE,
    is_approved boolean NOT NULL
);
