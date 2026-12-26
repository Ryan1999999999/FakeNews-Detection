liar = LOAD '/data/liar_raw/part-m-00000' USING PigStorage('\t') AS (
  id:chararray, label:chararray, statement:chararray, subject:chararray,
  speaker:chararray, job_title:chararray, state_info:chararray, party:chararray,
  barely_true:int, false_count:int, half_true:int, mostly_true:int, pants_fire:int,
  context:chararray
);

par_label = GROUP liar BY label;
cnt = FOREACH par_label GENERATE group AS label, COUNT(liar) AS nb;

tout = GROUP cnt ALL;
total = FOREACH tout GENERATE SUM(cnt.nb) AS total;

res = FOREACH (CROSS cnt, total) GENERATE
  cnt::label AS label,
  ((cnt::label == 'true' OR cnt::label == 'mostly-true') ? 'fiable'
    : ((cnt::label == 'half-true') ? 'exclu' : 'douteux')) AS categorie,
  cnt::nb AS nb,
  ROUND_TO(100.0 * cnt::nb / total::total, 2) AS pourcentage;

DUMP res;

rmf /data/results/label_distribution
STORE res INTO '/data/results/label_distribution' USING PigStorage('\t');