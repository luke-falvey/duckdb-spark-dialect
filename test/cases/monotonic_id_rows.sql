-- monotonically_increasing_id() counts the rows of its operator from 0 in every query, and two calls in one projection
-- or filter count the same rows. Live 3.5.10 goldens.

-- @setup
CREATE TABLE mir (id INT, a STRING) USING parquet;

-- @setup
INSERT INTO mir VALUES (1, '1'), (2, 'x'), (3, NULL), (4, '40');

SELECT monotonically_increasing_id() x, monotonically_increasing_id() + 1 y;

SELECT monotonically_increasing_id() x, monotonically_increasing_id() y;

SELECT monotonically_increasing_id() x, id FROM VALUES (7) t(id);

SELECT id FROM mir WHERE monotonically_increasing_id() = monotonically_increasing_id() ORDER BY id;

SELECT count(*) c FROM (SELECT monotonically_increasing_id() a, monotonically_increasing_id() b FROM mir) WHERE a <> b;

SELECT count(DISTINCT x) c, count(DISTINCT y) d FROM (SELECT monotonically_increasing_id() x, monotonically_increasing_id() * 2 y, id FROM mir);

SELECT id, upper(a) u, monotonically_increasing_id() = monotonically_increasing_id() e FROM mir ORDER BY id;

SELECT x.id, monotonically_increasing_id() - monotonically_increasing_id() d, y.a FROM mir x JOIN mir y ON x.id = y.id ORDER BY x.id;

SELECT a, monotonically_increasing_id() - monotonically_increasing_id() d, count(*) c FROM mir GROUP BY a HAVING count(*) > 0 ORDER BY a;

SELECT id, (SELECT max(id) FROM mir y WHERE y.id = mir.id) m, monotonically_increasing_id() - monotonically_increasing_id() d FROM mir ORDER BY id;
