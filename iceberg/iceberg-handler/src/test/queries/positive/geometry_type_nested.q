-- Mask random uuid
--! qt:replace:/(\s+'uuid'=')\S+('\s*)/$1#Masked#$2/
-- SORT_QUERY_RESULTS

-- Geometry values nested in arrays, structs and maps
CREATE EXTERNAL TABLE geometry_nested (
    id INT,
    a ARRAY<GEOMETRY>,
    s STRUCT<g: GEOMETRY('EPSG:3857'), n: INT>,
    m MAP<STRING, GEOMETRY>
) STORED BY ICEBERG tblproperties('format-version'='3');

DESCRIBE geometry_nested;

SHOW CREATE TABLE geometry_nested;

-- Geometry elements are built from WKB with the CRS of their nested type
INSERT INTO geometry_nested SELECT 1,
    array(ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'OGC:CRS84'),
          ST_GeomFromWKB(unhex('010100000000000000000008400000000000001040'), 'OGC:CRS84')),
    named_struct('g', ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'EPSG:3857'), 'n', 1),
    map('k1', ST_GeomFromWKB(unhex('010100000000000000000008400000000000001040'), 'OGC:CRS84'),
        'k2', ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'OGC:CRS84'));

INSERT INTO geometry_nested SELECT 2,
    CAST(NULL AS ARRAY<GEOMETRY>),
    CAST(NULL AS STRUCT<g: GEOMETRY('EPSG:3857'), n: INT>),
    CAST(NULL AS MAP<STRING, GEOMETRY>);

INSERT INTO geometry_nested SELECT 3,
    array(CAST(NULL AS GEOMETRY)),
    named_struct('g', CAST(NULL AS GEOMETRY('EPSG:3857')), 'n', 3),
    map('k', CAST(NULL AS GEOMETRY));

SELECT id, size(a), hex(ST_AsBinary(a[0])), hex(ST_AsBinary(a[1])), hex(ST_AsBinary(s.g)), s.n,
    hex(ST_AsBinary(m['k1'])), hex(ST_AsBinary(m['k2'])), size(m)
FROM geometry_nested;

SELECT id, s.g IS NULL, a IS NULL, m IS NULL FROM geometry_nested;

SELECT id, pos, hex(ST_AsBinary(e)) FROM geometry_nested LATERAL VIEW posexplode(a) t AS pos, e;

SELECT id, k, hex(ST_AsBinary(v)) FROM geometry_nested LATERAL VIEW explode(m) t AS k, v;

SELECT id, ST_AsText(ST_GeomFromWKB(ST_AsBinary(s.g))) FROM geometry_nested WHERE s.g IS NOT NULL;

-- Filter and project on nested geometry values
SELECT id FROM geometry_nested WHERE s.g = ST_GeomFromWKB(unhex('0101000000000000000000F03F0000000000000040'), 'EPSG:3857');

SELECT id FROM geometry_nested WHERE array_contains(a, ST_GeomFromWKB(unhex('010100000000000000000008400000000000001040'), 'OGC:CRS84'));

-- Nested geometry types are kept by CTAS
CREATE TABLE geometry_nested_ctas STORED BY ICEBERG tblproperties('format-version'='3') AS
SELECT id, a, s, m FROM geometry_nested;

DESCRIBE geometry_nested_ctas;

SELECT id, size(a), hex(ST_AsBinary(s.g)), size(m) FROM geometry_nested_ctas;

-- Vectorized and non-vectorized reads return the same values
set hive.vectorized.execution.enabled=false;

SELECT id, hex(ST_AsBinary(a[0])), hex(ST_AsBinary(s.g)), hex(ST_AsBinary(m['k1'])) FROM geometry_nested;

set hive.vectorized.execution.enabled=true;

SELECT id, hex(ST_AsBinary(a[0])), hex(ST_AsBinary(s.g)), hex(ST_AsBinary(m['k1'])) FROM geometry_nested;
