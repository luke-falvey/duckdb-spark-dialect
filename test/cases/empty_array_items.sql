-- @matrix spark.sql.ansi.enabled=false,true
-- an out-of-range item of array(): NULL in a conditional, an error elsewhere under ANSI, also for the ARRAY<STRING>
-- array() is under legacy.createEmptyCollectionUsingStringType

-- @setup
CREATE TABLE d7 (id INT, s STRING, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO d7 VALUES (0, 'x', true), (1, NULL, NULL), (2, 'ab', false);

SELECT endswith(s, array()[0]) FROM d7;

SELECT CASE WHEN endswith(s, array()[0]) THEN 1 WHEN b THEN 2 ELSE 3 END FROM d7;

SELECT id FROM d7 WHERE CASE WHEN endswith(s, array()[0]) THEN NULL WHEN b THEN NULL ELSE id > 1 END;

SELECT id FROM d7 WHERE endswith(s, array()[0]);

SELECT if(contains(s, array(NULL)[2]), 1, 2) FROM d7;

SELECT if(s = array()[0], 1, 2) AS c FROM d7;

SELECT id FROM d7 WHERE if(s = array()[0], false, true);

SELECT if(startswith(array()[0], s), 1, 2) FROM d7;

SELECT concat(s, array()[1]) FROM d7;

SELECT upper(array()[1]), length(array()[1]) FROM d7;

SELECT id FROM d7 WHERE CASE WHEN upper(array()[0]) = s THEN false ELSE true END;

SELECT nvl(array()[1], s) FROM d7;

SELECT coalesce(s, array()[0]) FROM d7;

SELECT isnull(array()[0]) FROM d7;

SELECT if(s = split('a,b', ',')[5], 1, 2) FROM d7;

SET spark.sql.legacy.createEmptyCollectionUsingStringType=true;

SELECT endswith(s, array()[0]) FROM d7;

SELECT CASE WHEN endswith(s, array()[0]) THEN 1 WHEN b THEN 2 ELSE 3 END FROM d7;

SELECT id FROM d7 WHERE CASE WHEN endswith(s, array()[0]) THEN NULL WHEN b THEN NULL ELSE id > 1 END;

SELECT id FROM d7 WHERE endswith(s, array()[0]);

SELECT if(contains(s, array(NULL)[2]), 1, 2) FROM d7;

SELECT if(s = array()[0], 1, 2) AS c FROM d7;

SELECT id FROM d7 WHERE if(s = array()[0], false, true);

SELECT if(startswith(array()[0], s), 1, 2) FROM d7;

SELECT concat(s, array()[1]) FROM d7;

SELECT upper(array()[1]), length(array()[1]) FROM d7;

SELECT id FROM d7 WHERE CASE WHEN upper(array()[0]) = s THEN false ELSE true END;

SELECT nvl(array()[1], s) FROM d7;

SELECT coalesce(s, array()[0]) FROM d7;

SELECT isnull(array()[0]) FROM d7;

SELECT if(s = split('a,b', ',')[5], 1, 2) FROM d7;

RESET spark.sql.legacy.createEmptyCollectionUsingStringType;
