-- DROP / DESCRIBE FUNCTION of a function that does not exist or is built in.

DROP FUNCTION nope;

DROP FUNCTION IF EXISTS nope;

DROP FUNCTION abs;

DROP TEMPORARY FUNCTION nope;

DROP TEMPORARY FUNCTION abs;

DESCRIBE FUNCTION nope;

SELECT nope(1);

DROP FUNCTION default.nope;
