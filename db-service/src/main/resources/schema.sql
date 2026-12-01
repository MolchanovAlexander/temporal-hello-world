CREATE TABLE IF NOT EXISTS drone_position (
    id BIGINT PRIMARY KEY,
    timestamp BIGINT,
    drone_id TEXT NOT NULL DEFAULT 'UNKNOWN',
    pos1 TEXT NOT NULL,
    pos2 TEXT NOT NULL
);

ALTER TABLE drone_position ADD COLUMN IF NOT EXISTS timestamp BIGINT;
ALTER TABLE drone_position ADD COLUMN IF NOT EXISTS drone_id TEXT NOT NULL DEFAULT 'UNKNOWN';

CREATE SEQUENCE IF NOT EXISTS drone_position_id_seq;
ALTER SEQUENCE drone_position_id_seq OWNED BY drone_position.id;
ALTER TABLE drone_position
    ALTER COLUMN id SET DEFAULT nextval('drone_position_id_seq');

SELECT setval(
    'drone_position_id_seq',
    GREATEST(
        COALESCE((SELECT MAX(id) + 1 FROM drone_position), 1),
        (SELECT last_value + CASE WHEN is_called THEN 1 ELSE 0 END
         FROM drone_position_id_seq)
    ),
    false
);
