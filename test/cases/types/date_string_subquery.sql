-- @config spark.sql.ansi.enabled=true
select
    (select cast(null as date))
    - (select cast(raise_error('unused') as string)) as elapsed;

select (select date '1970-01-02') - (select '1970-01-01') as elapsed;

select
    (select date '1970-01-02')
    - (select cast(raise_error('used') as string)) as elapsed;

select
    (select cast(null as date))
    - (select s from values ('a'), ('b') as inputs (s)) as elapsed;

select
    (select date '1970-01-02')
    - (select s from values ('a'), ('b') as inputs (s)) as elapsed;
