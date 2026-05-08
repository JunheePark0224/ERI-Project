-- =====================================================
-- 06_insights.sql
-- 인사이트 2, 3 분석 및 결과 export
-- =====================================================

USE eri_project;

-- -------------------------------------------------------
-- 인사이트 2: 2019→2024 유형 변화 구 탐지
-- B→A: 잠재 위험이 현실화된 지역
-- -------------------------------------------------------
SELECT
    m2019.region_key,
    m2019.sido_short,
    m2019.matrix_type AS type_2019,
    m2024.matrix_type AS type_2024
FROM
    (SELECT region_key, sido_short, matrix_type
     FROM matrix_yearly WHERE year = 2019) AS m2019
JOIN
    (SELECT region_key, matrix_type
     FROM matrix_yearly WHERE year = 2024) AS m2024
ON m2019.region_key = m2024.region_key
WHERE m2019.matrix_type != m2024.matrix_type
ORDER BY m2019.sido_short, m2019.region_key;

-- export
SELECT
    m2019.region_key,
    m2019.sido_short,
    m2019.matrix_type AS type_2019,
    m2024.matrix_type AS type_2024
FROM
    (SELECT region_key, sido_short, matrix_type
     FROM matrix_yearly WHERE year = 2019) AS m2019
JOIN
    (SELECT region_key, matrix_type
     FROM matrix_yearly WHERE year = 2024) AS m2024
ON m2019.region_key = m2024.region_key
WHERE m2019.matrix_type != m2024.matrix_type
INTO OUTFILE 'C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/insight2_type_change.csv'
FIELDS TERMINATED BY ','
ENCLOSED BY '"'
LINES TERMINATED BY '\r\n';

-- -------------------------------------------------------
-- 인사이트 3: B유형 중 ERI 상승 구 (위험 악화 중)
-- 현재 선제투자 유형이면서 구조적 취약성이 악화되는 지역
-- -------------------------------------------------------
SELECT
    e.region_key,
    e.sido_short,
    ROUND(e.avg_eri, 2)                                            AS avg_eri,
    ROUND(e.avg_ltc, 4)                                            AS avg_ltc,
    ROUND(c2019.yearly_avg_eri, 2)                                 AS eri_2019,
    ROUND(c2024.yearly_avg_eri, 2)                                 AS eri_2024,
    ROUND(c2024.yearly_avg_eri - c2019.yearly_avg_eri, 3)          AS eri_change
FROM matrix e
JOIN eri_yearly_change c2019
    ON e.region_key = c2019.region_key AND c2019.year = 2019
JOIN eri_yearly_change c2024
    ON e.region_key = c2024.region_key AND c2024.year = 2024
WHERE e.matrix_type = 'B: 선제투자'
ORDER BY eri_change DESC;

-- export
SELECT
    e.region_key,
    e.sido_short,
    ROUND(e.avg_eri, 2)                                            AS avg_eri,
    ROUND(e.avg_ltc, 4)                                            AS avg_ltc,
    ROUND(c2019.yearly_avg_eri, 2)                                 AS eri_2019,
    ROUND(c2024.yearly_avg_eri, 2)                                 AS eri_2024,
    ROUND(c2024.yearly_avg_eri - c2019.yearly_avg_eri, 3)          AS eri_change
FROM matrix e
JOIN eri_yearly_change c2019
    ON e.region_key = c2019.region_key AND c2019.year = 2019
JOIN eri_yearly_change c2024
    ON e.region_key = c2024.region_key AND c2024.year = 2024
WHERE e.matrix_type = 'B: 선제투자'
INTO OUTFILE 'C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/insight3_b_type_rising.csv'
FIELDS TERMINATED BY ','
ENCLOSED BY '"'
LINES TERMINATED BY '\r\n';