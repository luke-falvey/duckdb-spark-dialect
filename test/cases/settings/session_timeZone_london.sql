-- @config spark.sql.session.timeZone=Europe/London
-- the offset and abbreviation of an instant in an overlap (London 2024-10-27: BST ends at 01:00 UTC)

SELECT from_unixtime(1729989000, 'yyyy-MM-dd HH:mm XXX z'), from_unixtime(1729992600, 'yyyy-MM-dd HH:mm XXX z'), from_unixtime(1729992600, 'Z zzzz');

SELECT date_format(timestamp_seconds(1729989000), 'XXX z'), date_format(timestamp_seconds(1729992600), 'XXX z'), date_format(TIMESTAMP '2024-10-27 01:30:00', 'XXX z'), unix_seconds(timestamp_seconds(1729992600));
