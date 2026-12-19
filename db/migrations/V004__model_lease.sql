ALTER TABLE moderation_results
    ADD COLUMN model_owner uuid,
    ADD COLUMN model_lease_until timestamptz;
