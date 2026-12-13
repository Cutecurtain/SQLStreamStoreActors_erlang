-- One row per supervisor. No child column. streams must already exist.
-- insert_cursor and update_cursor bind id, then version, then position.
-- Integer parameters are decimal text. CAST AS SIGNED is a signed bigint.
-- The INT version column casts that assignment. Do not reorder the markers.

-- op: ensure
CREATE TABLE IF NOT EXISTS actor_supervisor_cursor (
    supervisor_id_internal INT    NOT NULL,
    read_from_version      INT    NOT NULL,
    read_from_position     BIGINT NOT NULL,
    CONSTRAINT pk_actor_supervisor_cursor PRIMARY KEY (supervisor_id_internal),
    CONSTRAINT fk_actor_supervisor_cursor_stream
        FOREIGN KEY (supervisor_id_internal) REFERENCES streams (id_internal)
        ON DELETE CASCADE
) ENGINE = InnoDB
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

-- op: read_cursor
SELECT c.read_from_version, c.read_from_position
FROM actor_supervisor_cursor AS c
INNER JOIN streams AS s ON s.id_internal = c.supervisor_id_internal
WHERE s.id_original = ?;

-- op: insert_cursor
INSERT INTO actor_supervisor_cursor (
    supervisor_id_internal,
    read_from_version,
    read_from_position
)
SELECT s.id_internal, p.read_from_version, p.read_from_position
FROM (
    SELECT ? AS id_original,
           CAST(? AS SIGNED) AS read_from_version,
           CAST(? AS SIGNED) AS read_from_position
) AS p
INNER JOIN streams AS s ON s.id_original = p.id_original;

-- op: update_cursor
UPDATE actor_supervisor_cursor AS c
INNER JOIN streams AS s ON s.id_internal = c.supervisor_id_internal
INNER JOIN (
    SELECT ? AS id_original,
           CAST(? AS SIGNED) AS read_from_version,
           CAST(? AS SIGNED) AS read_from_position
) AS p ON s.id_original = p.id_original
SET c.read_from_version = p.read_from_version,
    c.read_from_position = p.read_from_position;
