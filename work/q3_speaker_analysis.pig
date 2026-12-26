liar = LOAD '/data/liar_raw/part-m-00000' USING PigStorage('\t') AS (
  id:chararray, label:chararray, statement:chararray, subject:chararray,
  speaker:chararray, job_title:chararray, state_info:chararray, party:chararray,
  barely_true:int, false_count:int, half_true:int, mostly_true:int, pants_fire:int,
  context:chararray
);

base = FOREACH liar GENERATE
  speaker,
  ((label == 'true' OR label == 'mostly-true') ? 1 : 0) AS fiable,
  ((label == 'barely-true' OR label == 'false' OR label == 'pants-fire') ? 1 : 0) AS douteux,
  ((label == 'half-true') ? 1 : 0) AS exclu;

par_orateur = GROUP base BY speaker;

stats = FOREACH par_orateur GENERATE
  group AS speaker,
  COUNT(base) AS nb_total,
  SUM(base.fiable) AS nb_fiable,
  SUM(base.douteux) AS nb_douteux,
  SUM(base.exclu) AS nb_exclu,
  ROUND_TO(100.0 * SUM(base.douteux) / (SUM(base.fiable) + SUM(base.douteux)), 2) AS pct_douteux;

res = FILTER stats BY nb_total >= 10;
res_tri = ORDER res BY pct_douteux DESC, nb_total DESC;
DUMP res_tri;

rmf /data/results/speaker_analysis
STORE res_tri INTO '/data/results/speaker_analysis' USING PigStorage('\t');