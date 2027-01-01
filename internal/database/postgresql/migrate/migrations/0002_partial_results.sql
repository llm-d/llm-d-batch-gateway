-- Copyright 2026 The llm-d Authors
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

ALTER TABLE batch_items
    ADD COLUMN published_seq BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN results_retention_seconds BIGINT,
    ADD COLUMN results_expires_at BIGINT,
    ADD COLUMN results_purged_at BIGINT;

ALTER TABLE batch_entries
    ADD COLUMN publication_seq BIGINT
        CHECK (publication_seq IS NULL OR publication_seq > 0);

CREATE UNIQUE INDEX idx_batch_entries_publication_seq
    ON batch_entries (batch_id, publication_seq ASC)
    WHERE publication_seq IS NOT NULL;

CREATE INDEX idx_batch_items_results_expiry
    ON batch_items (results_expires_at)
    WHERE results_expires_at IS NOT NULL AND results_purged_at IS NULL;

ALTER TABLE batch_items
    ADD CONSTRAINT chk_batch_items_results_expiry
    CHECK (
        results_retention_seconds IS NULL
        OR results_retention_seconds <= 0
        OR status::jsonb->>'status' NOT IN ('completed', 'failed', 'expired', 'cancelled')
        OR results_expires_at IS NOT NULL
    );
