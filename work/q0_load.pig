liar = LOAD '/data/liar_raw/part-m-00000' USING PigStorage('\t') AS (
  id:chararray, label:chararray, statement:chararray, subject:chararray,
  speaker:chararray, job_title:chararray, state_info:chararray, party:chararray,
  barely_true:int, false_count:int, half_true:int, mostly_true:int, pants_fire:int,
  context:chararray
);

DESCRIBE liar;

tout = GROUP liar ALL;
nb = FOREACH tout GENERATE COUNT(liar);
DUMP nb;