-- Mask random uuid
--! qt:replace:/(\s+'uuid'=')\S+('\s*)/$1#Masked#$2/
-- Mask random snapshot id
--! qt:replace:/('current-snapshot-id'=')\d+/$1#SnapshotId#/
-- Mask current-snapshot-timestamp-ms
--! qt:replace:/('current-snapshot-timestamp-ms'=')\d+/$1#Masked#/
-- SORT_QUERY_RESULTS

-- Geometry columns with the default CRS (OGC:CRS84), an explicit CRS and a column comment
CREATE EXTERNAL TABLE geometry_test_basic (
    id INT,
    geom GEOMETRY,
    geom_3857 GEOMETRY('EPSG:3857') COMMENT 'web mercator'
) STORED BY ICEBERG tblproperties('format-version'='3');

DESCRIBE geometry_test_basic;

SHOW CREATE TABLE geometry_test_basic;

-- The default CRS written explicitly is normalized, CRS names are case-insensitive, and GEOMETRY is a
-- non-reserved keyword that can be used as a column name
CREATE EXTERNAL TABLE geometry_test_crs (
    geometry GEOMETRY,
    geom_crs84 GEOMETRY('OGC:CRS84'),
    geom_lower GEOMETRY('epsg:32633')
) STORED BY ICEBERG tblproperties('format-version'='3');

DESCRIBE geometry_test_crs;

-- Geometry values are WKB with the CRS of their type; ST_GeomFromWKB builds them from binary WKB
INSERT INTO geometry_test_basic VALUES
(1, ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'OGC:CRS84'),
    ST_GeomFromWKB(unhex('010100000000000000000008400000000000001040'), 'EPSG:3857')),
(2, ST_GeomFromWKB(unhex('010100000000000000000008400000000000001040'), 'OGC:CRS84'), NULL),
(3, NULL, NULL),
(4, ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'OGC:CRS84'),
    ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'EPSG:3857'));

SELECT id, hex(ST_AsBinary(geom)), hex(ST_AsBinary(geom_3857)) FROM geometry_test_basic;

-- WKB variety: big endian, Z coordinate, empty point, line string, polygon with a hole, multi polygon and
-- geometry collection. The ESRI functions do not support geometry collections
CREATE EXTERNAL TABLE geometry_test_shapes (id INT, shape STRING, geom GEOMETRY)
STORED BY ICEBERG tblproperties('format-version'='3');

INSERT INTO geometry_test_shapes VALUES
(1, 'big endian point', ST_GeomFromWKB(unhex('00000000013FF00000000000004000000000000000'), 'OGC:CRS84')),
(2, 'point z', ST_GeomFromWKB(unhex('01E9030000000000000000F03F00000000000000400000000000000840'), 'OGC:CRS84')),
(3, 'empty point', ST_GeomFromWKB(unhex('0101000000000000000000F87F000000000000F87F'), 'OGC:CRS84')),
(4, 'line string', ST_GeomFromWKB(unhex('01020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F'), 'OGC:CRS84'));

INSERT INTO geometry_test_shapes
SELECT 5, 'polygon with hole',
    ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 3 2, 3 3, 2 3, 2 2))')), 'OGC:CRS84')
UNION ALL
SELECT 6, 'multi polygon',
    ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), ((5 5, 6 5, 6 6, 5 5)))')), 'OGC:CRS84');

-- GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (0 0, 1 1))
INSERT INTO geometry_test_shapes VALUES
(7, 'geometry collection', ST_GeomFromWKB(unhex('0107000000020000000101000000000000000000F03F000000000000004001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F'), 'OGC:CRS84'));

SELECT id, shape, hex(ST_AsBinary(geom)), length(ST_AsBinary(geom)) FROM geometry_test_shapes;

SELECT id, shape, ST_AsText(ST_GeomFromWKB(ST_AsBinary(geom))) FROM geometry_test_shapes WHERE id <> 7;

-- Filters
SELECT id FROM geometry_test_basic WHERE geom IS NOT NULL AND geom_3857 IS NULL;

SELECT id FROM geometry_test_basic WHERE geom IS NULL;

SELECT id FROM geometry_test_basic WHERE geom = ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'OGC:CRS84');

SELECT id FROM geometry_test_basic WHERE geom <> ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'OGC:CRS84');

SELECT id FROM geometry_test_basic
WHERE geom IN (ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'OGC:CRS84'),
               ST_GeomFromWKB(unhex('010100000000000000000008400000000000001040'), 'OGC:CRS84'));

-- Geometry values compare by their WKB bytes, so they can be grouped, sorted, deduplicated and joined
SELECT hex(ST_AsBinary(geom)), count(*) FROM geometry_test_basic GROUP BY geom;

SELECT DISTINCT hex(ST_AsBinary(geom)) FROM geometry_test_basic;

SELECT count(DISTINCT geom), count(geom), count(*) FROM geometry_test_basic;

SELECT id, hex(ST_AsBinary(geom)) FROM geometry_test_basic ORDER BY geom, id;

SELECT a.id, b.id FROM geometry_test_basic a JOIN geometry_test_basic b ON a.geom = b.geom;

SELECT hex(ST_AsBinary(min(geom))), hex(ST_AsBinary(max(geom))) FROM geometry_test_basic;

-- Geometry values can be processed by the ESRI spatial functions through WKB
SELECT id, ST_AsText(ST_GeomFromWKB(ST_AsBinary(geom))) FROM geometry_test_basic WHERE geom IS NOT NULL;

SELECT id, ST_Intersects(ST_GeomFromWKB(ST_AsBinary(geom)), ST_GeomFromText('POLYGON ((0 0, 2 0, 2 3, 0 3, 0 0))'))
FROM geometry_test_basic WHERE geom IS NOT NULL;

-- Schema evolution: add, rename with a comment, replace and drop geometry columns
ALTER TABLE geometry_test_basic ADD COLUMNS (geom_4326 GEOMETRY('EPSG:4326'));

DESCRIBE geometry_test_basic;

INSERT INTO geometry_test_basic VALUES
(5, NULL, NULL, ST_GeomFromWKB(ST_AsBinary(ST_Point(5, 6)), 'EPSG:4326'));

SELECT id, ST_AsText(ST_GeomFromWKB(ST_AsBinary(geom_4326))) FROM geometry_test_basic;

ALTER TABLE geometry_test_basic CHANGE COLUMN geom_4326 geom_wgs84 GEOMETRY('EPSG:4326') COMMENT 'renamed';

DESCRIBE geometry_test_basic;

SELECT id, hex(ST_AsBinary(geom_wgs84)) FROM geometry_test_basic WHERE geom_wgs84 IS NOT NULL;

-- CTAS preserves geometry column types from the query schema
CREATE TABLE geometry_test_ctas STORED BY ICEBERG tblproperties('format-version'='3') AS
SELECT * FROM geometry_test_basic;

DESCRIBE geometry_test_ctas;

SELECT id, hex(ST_AsBinary(geom)), hex(ST_AsBinary(geom_3857)), hex(ST_AsBinary(geom_wgs84))
FROM geometry_test_ctas;

-- CTLT preserves geometry column types from the source table
CREATE TABLE geometry_test_ctlt LIKE geometry_test_basic STORED BY ICEBERG tblproperties('format-version'='3');

DESCRIBE geometry_test_ctlt;

INSERT INTO geometry_test_ctlt SELECT * FROM geometry_test_basic;

SELECT id, hex(ST_AsBinary(geom)), hex(ST_AsBinary(geom_3857)), hex(ST_AsBinary(geom_wgs84))
FROM geometry_test_ctlt;

ALTER TABLE geometry_test_ctlt REPLACE COLUMNS (id INT, geom_3857 GEOMETRY('EPSG:3857') COMMENT 'web mercator');

DESCRIBE geometry_test_ctlt;

ALTER TABLE geometry_test_ctas DROP COLUMN geom_wgs84;

DESCRIBE geometry_test_ctas;

-- Views keep the geometry type and CRS of their columns
CREATE VIEW geometry_test_view AS SELECT id, geom_3857 FROM geometry_test_basic WHERE geom_3857 IS NOT NULL;

DESCRIBE geometry_test_view;

SELECT id, hex(ST_AsBinary(geom_3857)) FROM geometry_test_view;

-- Avro data files store geometry values as binary
CREATE EXTERNAL TABLE geometry_test_avro (id INT, geom GEOMETRY('EPSG:3857'))
STORED BY ICEBERG STORED AS AVRO tblproperties('format-version'='3');

INSERT INTO geometry_test_avro SELECT id, geom_3857 FROM geometry_test_basic;

DESCRIBE geometry_test_avro;

SELECT id, hex(ST_AsBinary(geom)) FROM geometry_test_avro;
