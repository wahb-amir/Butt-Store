ALTER TABLE IF EXISTS background_jobs
ADD COLUMN worker_id UUID,
ADD COLUMN execution_id UUID,
ADD COLUMN lease_generation BIGINT NOT NULL DEFAULT 0;