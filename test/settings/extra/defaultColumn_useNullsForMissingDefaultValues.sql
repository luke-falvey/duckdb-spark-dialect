-- false: an INSERT with a column list that omits a column without a default is CANNOT_FIND_DATA (also when another
-- omitted column has a default, and for INSERT OVERWRITE); a full column list and a default are controls
-- @setup
CREATE TABLE dcn_t (a INT, b INT DEFAULT 5, c INT) USING parquet;

INSERT INTO dcn_t (a, c) VALUES (1, 2);

INSERT INTO dcn_t (a) VALUES (3);

INSERT OVERWRITE dcn_t (a, b) VALUES (4, 5);

INSERT INTO dcn_t (a, b, c) VALUES (6, 7, 8);

SELECT * FROM dcn_t ORDER BY a;
