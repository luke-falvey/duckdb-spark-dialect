-- parse_url: java.net.URI's rules, and INVALID_URL under ANSI

-- @setup
CREATE TEMPORARY VIEW urls AS SELECT * FROM VALUES
  (0, 'http://a.com/p?q=1#f'),
  (1, 'http://u:p@h.com:80/x/y?k=v&z=2#r'),
  (2, 'mailto:a@b.com?x=1'),
  (3, '//host/p'),
  (4, '/a/b?c'),
  (5, 'a/b'),
  (6, 'a'),
  (7, ''),
  (8, '#f'),
  (9, '?q'),
  (10, 'http:'),
  (11, 'http:/'),
  (12, 'http://'),
  (13, 'http:///p'),
  (14, 'http://?q'),
  (15, 'http://#f'),
  (16, 'file:///etc/x'),
  (17, 'HTTP://A.com'),
  (18, '1http://a'),
  (19, '+a://b'),
  (20, 'a+b-c.d://e'),
  (21, ':x'),
  (22, 'http://a b/'),
  (23, 'http://a/b c'),
  (24, 'http://a/%zz'),
  (25, 'http://a/%41'),
  (26, 'http://a/%4'),
  (27, 'http://a%41/x'),
  (28, 'http://a%zz/x'),
  (29, 'http://a_b.com/x'),
  (30, 'http://-a.com'),
  (31, 'http://a-.com'),
  (32, 'http://a.b-c.com'),
  (33, 'http://a.1b'),
  (34, 'http://a.1'),
  (35, 'http://1'),
  (36, 'http://1.2.3'),
  (37, 'http://1.2.3.4'),
  (38, 'http://1.2.3.256'),
  (39, 'http://1.2.3.4.5'),
  (40, 'http://1.2.3.4:80/'),
  (41, 'http://1.2.3.4x'),
  (42, 'http://01.2.3.4'),
  (43, 'http://a.com.'),
  (44, 'http://a..com'),
  (45, 'http://.a'),
  (46, 'http://a.com:'),
  (47, 'http://a.com:x'),
  (48, 'http://a.com:99999999999'),
  (49, 'http://a.com:80:90'),
  (50, 'http://u@v@h'),
  (51, 'http://u@'),
  (52, 'http://@h'),
  (53, 'http://u:%41@h'),
  (54, 'http://[::1]/x'),
  (55, 'http://[::1]:80'),
  (56, 'http://[1:2:3:4:5:6:7:8]'),
  (57, 'http://[1:2:3:4:5:6:7]'),
  (58, 'http://[::1.2.3.4]'),
  (59, 'http://[1::2::3]'),
  (60, 'http://[::g]'),
  (61, 'http://[::1'),
  (62, 'http://::1]'),
  (63, 'http://[fe80::1%eth0]'),
  (64, 'http://[fe80::1%]'),
  (65, 'http://[]'),
  (66, 'http://é.com/é?é#é'),
  (67, 'http://a/é?x=é'),
  (68, 'http://a/ '),
  (69, 'http://a/x[1]'),
  (70, 'http://a/?x[1]'),
  (71, 'http://a/?x{1}'),
  (72, 'http://a/x"y'),
  (73, 'http://a/<x>'),
  (74, 'http://a/x\y'),
  (75, 'http://a/x^y'),
  (76, 'http://a/x'),
  (77, 'http://a/`x'),
  (78, 'http://a/x;y=1,2'),
  (79, 'http://a$b/x'),
  (80, 'http://a,b'),
  (81, 'http://a&b=c'),
  (82, 'urn:isbn:123'),
  (83, 'urn:#f'),
  (84, 'x:y z'),
  (85, 'x:%zz'),
  (86, 'data:text/plain,hi'),
  (87, 'jdbc:mysql://h/db'),
  (88, 'http://h?a=1&a=2&b'),
  (89, 'http://h?a=%20b'),
  (90, 'http://h#'),
  (91, 'http://h?'),
  (92, 'http://h/?#'),
  (93, 'http://h##'),
  (94, 'http://h/a#b#c'),
  (95, 'http://a:b@c:d@e.com/'),
  (96, 'http://a@[::1]'),
  (97, 'https://spark.apache.org/path?query=1') AS t(i, u);

SELECT i, parse_url(u, 'HOST'), parse_url(u, 'PATH'), parse_url(u, 'QUERY'), parse_url(u, 'REF'), parse_url(u, 'PROTOCOL'), parse_url(u, 'FILE'), parse_url(u, 'AUTHORITY'), parse_url(u, 'USERINFO') FROM urls ORDER BY i;

SELECT i, parse_url(u, 'QUERY', 'a'), parse_url(u, 'QUERY', 'q'), parse_url(u, 'HOST', 'a'), parse_url(u, 'host'), parse_url(u, 'QUERY', NULL) FROM urls ORDER BY i;

-- @setup
SET spark.sql.ansi.enabled=true;

SELECT parse_url('http://a b/', 'HOST');

SELECT parse_url('http://a/%zz', 'HOST');

SELECT parse_url('http://a.com:x', 'HOST');

SELECT parse_url('http://', 'HOST');

SELECT parse_url('1http://a', 'HOST');

SELECT parse_url('http://a_b.com/x', 'HOST');

SELECT parse_url('a/b', 'HOST');

SELECT parse_url('', 'HOST');

SELECT parse_url('http://a/<x>', 'HOST');

SELECT parse_url('http://[::1', 'HOST');

SELECT parse_url('inva lid', 'QUERY', 'q');

SELECT parse_url('inva lid', 'HOST', 'q');

SELECT parse_url(NULL, 'HOST'), parse_url('http://a', NULL);

SELECT parse_url('bad url', 'NOPE');

SELECT count(*) FROM urls WHERE i < 3 AND parse_url(u, 'HOST') = 'a.com';

SELECT try_element_at(array(parse_url('http://a', 'HOST')), 1);
