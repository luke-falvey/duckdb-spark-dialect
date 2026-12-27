-- INSERT INTO t VALUES (row), (row): the inline table's column has the common type of its rows before it is stored

-- @setup
CREATE TABLE ivt(id INT, s STRING, d DATE, t TIMESTAMP, c DECIMAL(5,2), a ARRAY<BIGINT>, v INTERVAL DAY TO SECOND, y INTERVAL YEAR TO MONTH) USING parquet;

INSERT INTO ivt (id, s) VALUES (1, 1), (2, 2.50), (3, NULL);

INSERT INTO ivt (id, s) VALUES (4, DATE'2024-01-01'), (5, TIMESTAMP'2024-01-01 01:00:00');

INSERT INTO ivt (id, s) VALUES (6, 1), (7, 2.5D), (8, 3L);

INSERT INTO ivt (id, s) VALUES (9, array(1)), (10, array(2.5));

INSERT INTO ivt (id, d) VALUES (11, DATE'2024-01-01'), (12, TIMESTAMP'2024-01-01 01:00:00');

INSERT INTO ivt (id, t) VALUES (13, DATE'2024-01-01'), (14, NULL), (15, TIMESTAMP'2024-01-01 01:00:00');

INSERT INTO ivt (id, c) VALUES (16, 1), (17, 1.255), (18, 2.5D);

INSERT INTO ivt (id, a) VALUES (19, array(1)), (20, array(2L)), (21, array());

INSERT INTO ivt (id, v, y) VALUES (22, INTERVAL '1 02:03:04' DAY TO SECOND, INTERVAL '1-2' YEAR TO MONTH), (23, INTERVAL '3' DAY, INTERVAL '5' MONTH);

INSERT INTO ivt (id, v) VALUES (24, INTERVAL '3' DAY);

INSERT INTO ivt (id, v) VALUES (25, INTERVAL '3' DAY), (26, INTERVAL '3' SECOND);

INSERT INTO ivt (id, s) VALUES (27, 1), (28, 'x');

INSERT INTO ivt (id, s) VALUES (29, 1), (30, 1);

INSERT INTO ivt (id, s) VALUES (1.4, 'a'), (2, 'b');

INSERT INTO ivt (id, s) SELECT * FROM VALUES (31, 1), (32, 2.50);

SELECT id, s, d, t, c, a FROM ivt ORDER BY id, s;

SELECT id, CAST(v AS STRING), CAST(y AS STRING) FROM ivt WHERE v IS NOT NULL ORDER BY id;
