CREATE TABLE zorder_test (
    ts timestamp,
    id int,
    data string)
WRITE LOCALLY ORDERED BY zorder(ts, id)
STORED BY iceberg STORED AS parquet;

INSERT INTO zorder_test VALUES
  (TIMESTAMP '2023-10-01 12:30:45.123999', 100, 'payload_A'),
  (TIMESTAMP '2023-10-01 12:30:45.123111', 200, 'payload_B'),
  (TIMESTAMP '2023-10-01 12:30:45.123555', 300, 'payload_C'),
  (TIMESTAMP '2023-10-01 12:30:45.123000', 400, 'payload_D'),
  (TIMESTAMP '2023-10-01 12:30:45.123999', 50, 'payload_E'),
  (TIMESTAMP '0000-01-01 00:00:00.000000', 1, 'payload_F'),
  (TIMESTAMP '1969-12-31 23:59:59.999998999', 1, 'payload_G'),
  (TIMESTAMP '1969-12-31 23:59:59.999999000', 0, 'payload_H'),
  (TIMESTAMP '1970-01-01 00:00:00.000000', 1, 'payload_I'),
  (TIMESTAMP '9999-12-31 23:59:59.999999', 1, 'payload_J');

SELECT * FROM zorder_test;
DROP TABLE zorder_test;
