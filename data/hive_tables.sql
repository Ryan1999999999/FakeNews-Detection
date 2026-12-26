CREATE DATABASE IF NOT EXISTS liar_db;
USE liar_db;

DROP TABLE IF EXISTS label_distribution;
CREATE EXTERNAL TABLE label_distribution (
  label STRING, categorie STRING, nb BIGINT, pourcentage DOUBLE)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE
LOCATION '/data/results/label_distribution';

DROP TABLE IF EXISTS party_analysis;
CREATE EXTERNAL TABLE party_analysis (
  party STRING, nb_total BIGINT, nb_fiable BIGINT, nb_douteux BIGINT, nb_exclu BIGINT, pct_douteux DOUBLE)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE
LOCATION '/data/results/party_analysis';

DROP TABLE IF EXISTS speaker_analysis;
CREATE EXTERNAL TABLE speaker_analysis (
  speaker STRING, nb_total BIGINT, nb_fiable BIGINT, nb_douteux BIGINT, nb_exclu BIGINT, pct_douteux DOUBLE)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE
LOCATION '/data/results/speaker_analysis';

DROP TABLE IF EXISTS subject_analysis;
CREATE EXTERNAL TABLE subject_analysis (
  sujet STRING, nb_total BIGINT, nb_fiable BIGINT, nb_douteux BIGINT, nb_exclu BIGINT, pct_douteux DOUBLE)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE
LOCATION '/data/results/subject_analysis';

DROP TABLE IF EXISTS political_statements_analysis;
CREATE EXTERNAL TABLE political_statements_analysis (
  id STRING, statement STRING, label STRING, speaker STRING, party_affiliation STRING, subject STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE
LOCATION '/data/results/political_statements_analysis';

DROP TABLE IF EXISTS speaker_history_analysis;
CREATE EXTERNAL TABLE speaker_history_analysis (
  label STRING, nb_avec_historique BIGINT, moy_historique DOUBLE, moy_pct_douteux_historique DOUBLE)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE
LOCATION '/data/results/speaker_history_analysis';
