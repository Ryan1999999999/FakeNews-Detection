liar = LOAD '/data/liar_raw/part-m-00000' USING PigStorage('\t') AS (
  id:chararray, label:chararray, statement:chararray, subject:chararray,
  speaker:chararray, job_title:chararray, state_info:chararray, party:chararray,
  barely_true:int, false_count:int, half_true:int, mostly_true:int, pants_fire:int,
  context:chararray
);

hist = FOREACH liar GENERATE
  label,
  (label == 'barely-true' ? (barely_true > 0 ? barely_true - 1 : 0) : barely_true) AS h_barely,
  (label == 'false'       ? (false_count > 0 ? false_count - 1 : 0) : false_count) AS h_false,
  (label == 'half-true'   ? (half_true > 0 ? half_true - 1 : 0)     : half_true)   AS h_half,
  (label == 'mostly-true' ? (mostly_true > 0 ? mostly_true - 1 : 0) : mostly_true) AS h_mostly,
  (label == 'pants-fire'  ? (pants_fire > 0 ? pants_fire - 1 : 0)   : pants_fire)  AS h_pants;

calc = FOREACH hist GENERATE
  label,
  (h_barely + h_false + h_half + h_mostly + h_pants) AS h_total,
  (h_barely + h_false + h_pants) AS h_douteux;

sans = FILTER calc BY h_total == 0;
n_sans = FOREACH (GROUP sans ALL) GENERATE COUNT(sans);
DUMP n_sans;

avec = FILTER calc BY h_total > 0;
ratio = FOREACH avec GENERATE label, h_total, (double)h_douteux / h_total * 100.0 AS pct_h;

res = FOREACH (GROUP ratio BY label) GENERATE
  group AS label,
  COUNT(ratio) AS nb_avec_historique,
  ROUND_TO(AVG(ratio.h_total), 2) AS moy_historique,
  ROUND_TO(AVG(ratio.pct_h), 2) AS moy_pct_douteux_historique;
DUMP res;

rmf /data/results/speaker_history_analysis
STORE res INTO '/data/results/speaker_history_analysis' USING PigStorage('\t');