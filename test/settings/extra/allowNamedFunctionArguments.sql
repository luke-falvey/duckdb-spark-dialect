-- named arguments (`name => value`): a parse error when the setting is off; when on, the functions with a signature
-- (mask, explode, explode_outer) take them in any order with defaults for the missing ones, the others reject them;
-- invalid uses (unknown or repeated name, positional after named); positional calls are the negative control

SELECT mask(str => 'AbCD123-@$#', upperChar => 'U', otherChar => '*');

SELECT mask('AbCD123-@$#', 'Y', digitChar => 'd');

SELECT mask(lowerChar => 'q', str => 'Ab1');

SELECT mask('Ab1', upperChar => NULL), mask(x, digitChar => '#') FROM VALUES ('Zz9') t(x);

SELECT upper(mask('Ab1', lowerChar => 'q'));

SELECT mask('Ab1', lowerchar => 'q');

SELECT mask('Ab1', lowerChar => 'q', lowerChar => 'r');

SELECT mask('Ab1', 'U', upperChar => 'V');

SELECT mask('Ab1', lowerChar => 'q', 'Z');

SELECT mask('Ab1', nope => 'q');

SELECT mask(lowerChar => 'q');

SELECT explode(collection => array(1, 2));

SELECT explode_outer(collection => CAST(NULL AS ARRAY<INT>));

SELECT upper(str => 'a');

SELECT mask('AbCD123-@$#', 'Y', 'z'), explode(array(1));
