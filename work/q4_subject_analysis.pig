liar = LOAD '/data/liar_raw/part-m-00000' USING PigStorage('\t') AS (
  id:chararray, label:chararray, statement:chararray, subject:chararray,
  speaker:chararray, job_title:chararray, state_info:chararray, party:chararray,
  barely_true:int, false_count:int, half_true:int, mostly_true:int, pants_fire:int,
  context:chararray
);

mots = FOREACH liar GENERATE
  FLATTEN(TOKENIZE(subject, ',')) AS sujet,
  ((label == 'true' OR label == 'mostly-true') ? 1 : 0) AS fiable,
  ((label == 'barely-true' OR label == 'false' OR label == 'pants-fire') ? 1 : 0) AS douteux,
  ((label == 'half-true') ? 1 : 0) AS exclu;

par_sujet = GROUP mots BY sujet;

res = FOREACH par_sujet GENERATE
  group AS sujet,
  COUNT(mots) AS nb_total,
  SUM(mots.fiable) AS nb_fiable,
  SUM(mots.douteux) AS nb_douteux,
  SUM(mots.exclu) AS nb_exclu,
  ROUND_TO(100.0 * SUM(mots.douteux) / (SUM(mots.fiable) + SUM(mots.douteux)), 2) AS pct_douteux;

res_tri = ORDER res BY nb_total DESC;
DUMP res_tri;

rmf /data/results/subject_analysis
STORE res_tri INTO '/data/results/subject_analysis' USING PigStorage('\t');