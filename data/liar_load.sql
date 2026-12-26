-- TP2 : creer la table LIAR dans MySQL et y charger le fichier fusionne
DROP TABLE IF EXISTS liar;

CREATE TABLE liar (
  id          VARCHAR(20) NOT NULL,
  label       VARCHAR(20),
  statement   TEXT,
  subject     VARCHAR(300),
  speaker     VARCHAR(100),
  job_title   VARCHAR(200),
  state_info  VARCHAR(100),
  party       VARCHAR(50),
  barely_true INT,
  false_count INT,
  half_true   INT,
  mostly_true INT,
  pants_fire  INT,
  context     VARCHAR(300),
  PRIMARY KEY (id)
) DEFAULT CHARSET=utf8mb4;

LOAD DATA LOCAL INFILE '/data/liar.tsv' INTO TABLE liar CHARACTER SET utf8mb4
  FIELDS TERMINATED BY '\t' ESCAPED BY '' LINES TERMINATED BY '\n'
  (id, label, statement, subject, speaker, job_title, state_info, party,
   barely_true, false_count, half_true, mostly_true, pants_fire, context);

-- Verification : attendu 12836
SELECT COUNT(*) AS lignes FROM liar;
SELECT label, COUNT(*) AS lignes FROM liar GROUP BY label ORDER BY lignes DESC;