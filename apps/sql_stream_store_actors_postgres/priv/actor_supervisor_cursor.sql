-- op: ensure
CREATE TABLE IF NOT EXISTS __schema__.actor_supervisor_cursor (
  supervisor_id_internal INT    NOT NULL,
  read_from_version      INT    NOT NULL,
  read_from_position     BIGINT NOT NULL,
  CONSTRAINT pk_actor_supervisor_cursor PRIMARY KEY (supervisor_id_internal),
  CONSTRAINT fk_actor_supervisor_cursor_streams
    FOREIGN KEY (supervisor_id_internal)
    REFERENCES __schema__.streams (id_internal)
    ON DELETE CASCADE
);

-- op: read_cursor
SELECT c.read_from_version, c.read_from_position
FROM __schema__.actor_supervisor_cursor AS c
JOIN __schema__.streams AS s
  ON s.id_internal = c.supervisor_id_internal
WHERE s.id_original = $1;

-- op: insert_cursor
INSERT INTO __schema__.actor_supervisor_cursor (
  supervisor_id_internal,
  read_from_version,
  read_from_position
)
SELECT s.id_internal, $2::int, $3::bigint
FROM __schema__.streams AS s
WHERE s.id_original = $1;

-- op: update_cursor
UPDATE __schema__.actor_supervisor_cursor AS c
SET read_from_version = $2::int,
    read_from_position = $3::bigint
FROM __schema__.streams AS s
WHERE c.supervisor_id_internal = s.id_internal
  AND s.id_original = $1;
