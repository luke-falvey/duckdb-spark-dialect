-- hash / xxhash64 of a map: an analysis error (false) or the hash of its entries (true); nested maps, columns, several
-- arguments, and arrays and structs as the negative control

SELECT xxhash64(map(1, 2));

SELECT hash(map('a', 1, 'b', 2)), hash(map());

SELECT hash(array(map(1, 2))), hash(struct(map(1, 2)));

SELECT hash(1, map(1, 2), 'x');

SELECT hash(m) FROM VALUES (map(1, 'a')), (map(2, 'b')) AS t(m) ORDER BY 1;

SELECT hash(array(1, 2)), hash(struct(1, 'a')), xxhash64(array(1));
