-- Rebuilds of the Picture that have been started, one row per rebuild id.
-- The primary key is what makes "empty the Picture for rebuild X" happen only once, no matter how many
-- instances of the application are started with the same rebuild id.
CREATE TABLE picture_rebuild (
    rebuild_id VARCHAR(100) PRIMARY KEY,
    started_at TIMESTAMPTZ  NOT NULL
);
