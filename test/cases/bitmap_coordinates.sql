-- @matrix spark.sql.ansi.enabled=false,true
select
    n,
    bitmap_bit_position(n) as bit_position,
    bitmap_bucket_number(n) as bucket_number
from values
    (-9223372036854775808L), (-32769L), (-32768L), (-1L), (0L),
    (1L), (32768L), (32769L), (9223372036854775807L), (null)
as coordinates(n)
order by n asc;

select
    bitmap_bit_position(-1.9D) as negative_fraction,
    bitmap_bit_position(32768.9BD) as decimal_position,
    bitmap_bucket_number(32768.9BD) as decimal_bucket,
    bitmap_bucket_number(0.9D) as zero_bucket;

select bitmap_bit_position('malformed') as bad_input;

select bitmap_bucket_number('malformed') as bad_input;

select bitmap_bit_position(cast('NaN' as double)) as nan_position;

select bitmap_bucket_number(9223372036854775808BD) as overflow_bucket;
