-- The fixture's objects. ${schema} and ${other} name the run's two schemas
-- in the fixture's database; statements end with a semicolon at the end of a
-- line. Unquoted names are stored in upper case. Each INSERT writes its rows
-- in one statement, so that a read returns them in that order.

CREATE SCHEMA ${schema};
CREATE SCHEMA ${other};

-- Every mapping rule, a collated string, a TIME precision the driver
-- misreads, and an unmapped type; read with boundary values and NULL. The
-- nanosecond columns, TIMESTAMP_NTZ and TIMESTAMP_LTZ at their default
-- precision 9, hold values within 1677 to 2262; the others span 0001 to
-- 9999.
CREATE TABLE ${schema}.VALUE_TYPES (
  ID NUMBER(38,0) NOT NULL,
  BIG INT,
  NARROW NUMBER(5,2),
  MEDIUM NUMBER(18,4),
  WIDEST NUMBER(38,4),
  RATIO FLOAT,
  LABEL VARCHAR,
  BOUNDED VARCHAR(10),
  FIXED CHAR(5),
  BYTES BINARY,
  DAY DATE,
  MOMENT TIME,
  WHOLE_SECONDS TIME(0),
  STAMP TIMESTAMP_NTZ,
  STAMP_MILLIS TIMESTAMP_NTZ(3),
  LOCAL_INSTANT TIMESTAMP_LTZ,
  OFFSET_INSTANT TIMESTAMP_TZ(6),
  FLAG BOOLEAN,
  FOLDED VARCHAR COLLATE 'en-ci',
  ODD_TIME TIME(7),
  DOCUMENT VARIANT
);
INSERT INTO ${schema}.VALUE_TYPES
  SELECT 1, 99999999999999999999999999999999999999, 999.99, 99999999999999.9999,
         9999999999999999999999999999999999.9999, 0.25::FLOAT, 'héllo', 'ten chars.', 'ab',
         TO_BINARY('00FF00', 'HEX'), '0001-01-01'::DATE, '00:00:00'::TIME, '00:00:00'::TIME(0),
         '1677-09-22 00:00:00'::TIMESTAMP_NTZ, '0001-01-01 00:00:00'::TIMESTAMP_NTZ(3),
         '1677-09-22 00:00:00 +00:00'::TIMESTAMP_TZ::TIMESTAMP_LTZ,
         '0001-01-01 00:00:00 +00:00'::TIMESTAMP_TZ(6), TRUE, 'A', '00:00:00'::TIME(7),
         PARSE_JSON('{"a": 1}')
  UNION ALL
  SELECT 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
         NULL, NULL, NULL, NULL, NULL, NULL
  UNION ALL
  SELECT 3, -99999999999999999999999999999999999999, -999.99, -99999999999999.9999,
         -9999999999999999999999999999999999.9999, 1.7976931348623157E308::FLOAT, '日本語', '',
         'abcde', TO_BINARY('', 'HEX'), '9999-12-31'::DATE, '23:59:59.999999'::TIME,
         '23:59:59'::TIME(0), '2262-04-11 00:00:00.999999'::TIMESTAMP_NTZ,
         '9999-12-31 23:59:59.999'::TIMESTAMP_NTZ(3),
         '2262-04-11 00:00:00.999999 +09:00'::TIMESTAMP_TZ::TIMESTAMP_LTZ,
         '9999-12-31 23:59:59.999999 +08:00'::TIMESTAMP_TZ(6), FALSE, 'b', NULL, NULL;

-- Values that cannot be carried exactly: digits below a microsecond, and a
-- nanosecond timestamp outside 1677 to 2262. One row each, so that the
-- driver reports the overflow from the result's first record.
CREATE TABLE ${schema}.FINE_TIMESTAMPS (ID NUMBER(38,0) NOT NULL, STAMP TIMESTAMP_NTZ);
INSERT INTO ${schema}.FINE_TIMESTAMPS VALUES (1, '2020-01-01 00:00:00.000000001');
CREATE TABLE ${schema}.FINE_TIMES (ID NUMBER(38,0) NOT NULL, MOMENT TIME);
INSERT INTO ${schema}.FINE_TIMES VALUES (1, '12:00:00.000000001');
CREATE TABLE ${schema}.ANCIENT_TIMESTAMPS (ID NUMBER(38,0) NOT NULL, STAMP TIMESTAMP_NTZ);
INSERT INTO ${schema}.ANCIENT_TIMESTAMPS VALUES (1, '0001-01-01 00:00:00');

-- Keys, which a standard table declares without enforcing them, a view,
-- and a table whose quoted name keeps its case.
CREATE TABLE ${schema}.PARENT (
  ID NUMBER(38,0) NOT NULL,
  LABEL VARCHAR COMMENT 'Shown to people',
  CONSTRAINT PARENT_PK PRIMARY KEY (ID),
  CONSTRAINT PARENT_LABEL_UK UNIQUE (LABEL)
) COMMENT = 'Parents of the fixture';
CREATE TABLE ${schema}.CHILD (
  ID NUMBER(38,0) NOT NULL,
  PARENT_ID NUMBER(38,0),
  CONSTRAINT CHILD_PK PRIMARY KEY (ID),
  CONSTRAINT CHILD_PARENT_FK FOREIGN KEY (PARENT_ID) REFERENCES ${schema}.PARENT (ID)
);
CREATE VIEW ${schema}.PARENT_VIEW AS SELECT ID FROM ${schema}.PARENT;
CREATE TABLE ${schema}."Mixed" ("lower" NUMBER(38,0));
CREATE TABLE ${other}.PARENT (ID NUMBER(38,0));

-- Filters: text without a collation, under en-ci and rtrim, and in a CHAR
-- column, and the other comparable types; NaN among floats, separately.
CREATE TABLE ${schema}.FILTERING (
  ID NUMBER(38,0) NOT NULL,
  LABEL VARCHAR,
  FOLDED VARCHAR COLLATE 'en-ci',
  CODE CHAR(3),
  SCORE FLOAT,
  DAY DATE,
  AMOUNT NUMBER(5,2),
  INSTANT TIMESTAMP_TZ,
  STAMP TIMESTAMP_NTZ,
  FLAG BOOLEAN,
  OTHER_LABEL VARCHAR,
  LOCAL_INSTANT TIMESTAMP_LTZ,
  TRIMMED VARCHAR COLLATE 'rtrim'
);
INSERT INTO ${schema}.FILTERING
  SELECT 1, 'a', 'A', 'a', 0.5::FLOAT, '2020-01-01'::DATE, 1.50,
         '2020-01-01 00:00:00 +00:00'::TIMESTAMP_TZ, '2020-01-01 00:00:00'::TIMESTAMP_NTZ, TRUE,
         'a', '2020-01-01 00:00:00 +00:00'::TIMESTAMP_TZ::TIMESTAMP_LTZ, 'a'
  UNION ALL
  SELECT 2, 'b', 'b', 'b', 2.5::FLOAT, NULL, -1.00,
         '2020-01-01 09:00:00 +09:00'::TIMESTAMP_TZ, '2020-06-01 00:00:00'::TIMESTAMP_NTZ, FALSE,
         'c', '2020-01-01 09:00:00 +09:00'::TIMESTAMP_TZ::TIMESTAMP_LTZ, 'b'
  UNION ALL
  SELECT 3, 'a ', 'a', 'a ', 1.5::FLOAT, '2021-01-01'::DATE, NULL,
         '2021-01-01 00:00:00 +00:00'::TIMESTAMP_TZ, NULL, TRUE, 'a ',
         '2021-01-01 00:00:00 +00:00'::TIMESTAMP_TZ::TIMESTAMP_LTZ, 'a ';

CREATE TABLE ${schema}.SCORES (ID NUMBER(38,0) NOT NULL, SCORE FLOAT);
INSERT INTO ${schema}.SCORES
  SELECT 1, 0.5::FLOAT UNION ALL SELECT 2, 'NaN'::FLOAT UNION ALL SELECT 3, 'inf'::FLOAT;

-- Tables the drift cases change, one each.
CREATE TABLE ${schema}.RETYPED (ID NUMBER(38,0) NOT NULL, AMOUNT NUMBER(38,0) NOT NULL);
CREATE TABLE ${schema}.NARROWED (ID NUMBER(38,0) NOT NULL, AMOUNT NUMBER(38,0) NOT NULL);
CREATE TABLE ${schema}.REMOVED (ID NUMBER(38,0) NOT NULL);
CREATE TABLE ${schema}.RELAXED (ID NUMBER(38,0) NOT NULL, AMOUNT NUMBER(38,0) NOT NULL);
CREATE TABLE ${schema}.TIGHTENED (ID NUMBER(38,0) NOT NULL, AMOUNT NUMBER(38,0));
INSERT INTO ${schema}.TIGHTENED VALUES (1, 1);

-- The waiting read, which counts generated rows for ten minutes before it
-- returns its one row, and the long read, a result of fifty million rows.
CREATE VIEW ${schema}.SLOW AS
  SELECT COUNT(*)::NUMBER(18,0) AS N FROM TABLE(GENERATOR(TIMELIMIT => 600));
CREATE VIEW ${schema}.ENDLESS AS
  SELECT SEQ8()::NUMBER(19,0) AS N FROM TABLE(GENERATOR(ROWCOUNT => 50000000));
