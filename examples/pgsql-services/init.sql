CREATE TABLE customers (
    id integer PRIMARY KEY,
    name text NOT NULL
);

INSERT INTO customers (id, name) VALUES
    (42, 'Ada Lovelace'),
    (7, 'Grace Hopper');
