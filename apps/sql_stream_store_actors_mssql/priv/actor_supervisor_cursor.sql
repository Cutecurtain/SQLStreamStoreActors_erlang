-- op: ensure
IF OBJECT_ID(N'__schema__.ActorSupervisorCursor', N'U') IS NULL
BEGIN
    CREATE TABLE __schema__.ActorSupervisorCursor (
        SupervisorIdInternal INT NOT NULL,
        ReadFromVersion INT NOT NULL,
        ReadFromPosition BIGINT NOT NULL,
        CONSTRAINT PK_ActorSupervisorCursor PRIMARY KEY CLUSTERED (SupervisorIdInternal),
        CONSTRAINT FK_ActorSupervisorCursor_Streams
            FOREIGN KEY (SupervisorIdInternal)
            REFERENCES __schema__.Streams (IdInternal)
            ON DELETE CASCADE
    );
END

-- op: read_cursor
SELECT c.ReadFromVersion, c.ReadFromPosition
FROM __schema__.ActorSupervisorCursor AS c
INNER JOIN __schema__.Streams AS s
    ON s.IdInternal = c.SupervisorIdInternal
WHERE s.IdOriginal = ?;

-- op: insert_cursor
-- A missing Streams row joins nothing and inserts nothing. A primary-key
-- clash is an error, not a zero count. Do not put a question mark in a
-- comment: the literal retry replaces markers in textual order.
INSERT INTO __schema__.ActorSupervisorCursor
    (SupervisorIdInternal, ReadFromVersion, ReadFromPosition)
SELECT
    s.IdInternal,
    CAST(v.ReadFromVersion AS INT),
    CAST(v.ReadFromPosition AS BIGINT)
FROM (
    SELECT ? AS IdOriginal, ? AS ReadFromVersion, ? AS ReadFromPosition
) AS v
INNER JOIN __schema__.Streams AS s
    ON s.IdOriginal = v.IdOriginal;

-- op: update_cursor
UPDATE c
SET
    c.ReadFromVersion = CAST(v.ReadFromVersion AS INT),
    c.ReadFromPosition = CAST(v.ReadFromPosition AS BIGINT)
FROM __schema__.ActorSupervisorCursor AS c
INNER JOIN __schema__.Streams AS s
    ON s.IdInternal = c.SupervisorIdInternal
INNER JOIN (
    SELECT ? AS IdOriginal, ? AS ReadFromVersion, ? AS ReadFromPosition
) AS v
    ON v.IdOriginal = s.IdOriginal;
