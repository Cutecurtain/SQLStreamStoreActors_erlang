-- op: ensure
CREATE TABLE IF NOT EXISTS actor_supervisor_cursor (
    supervisor_id_internal integer NOT NULL PRIMARY KEY REFERENCES streams(id_internal) ON DELETE CASCADE,
    read_from_version integer NOT NULL,
    read_from_position integer NOT NULL
);

-- op: read_cursor
SELECT read_from_version, read_from_position
FROM actor_supervisor_cursor
WHERE supervisor_id_internal = (
    SELECT id_internal FROM streams WHERE id_original = ?1
);

-- op: insert_cursor
INSERT INTO actor_supervisor_cursor (
    supervisor_id_internal,
    read_from_version,
    read_from_position
)
SELECT streams.id_internal, ?2, ?3
FROM streams
WHERE streams.id_original = ?1;

-- op: update_cursor
UPDATE actor_supervisor_cursor
SET read_from_version = ?2,
    read_from_position = ?3
WHERE supervisor_id_internal = (
    SELECT id_internal FROM streams WHERE id_original = ?1
);
