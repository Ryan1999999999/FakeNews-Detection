liar = LOAD '/data/liar_raw/part-m-00000' USING PigStorage('\t') AS (
  id:chararray, label:chararray, statement:chararray, subject:chararray,
  speaker:chararray, job_title:chararray, state_info:chararray, party:chararray,
  barely_true:int, false_count:int, half_true:int, mostly_true:int, pants_fire:int,
  context:chararray
);

avec_texte = FILTER liar BY statement IS NOT NULL AND SIZE(TRIM(statement)) > 0;

sel = FOREACH avec_texte GENERATE
  id, statement, label, speaker, party AS party_affiliation, subject;

ech = LIMIT sel $N;

tout = GROUP ech ALL;
nb = FOREACH tout GENERATE COUNT(ech);
DUMP nb;

rows = LIMIT ech 3;
DUMP rows;

rmf /data/results/political_statements_analysis
STORE ech INTO '/data/results/political_statements_analysis' USING PigStorage('\t');