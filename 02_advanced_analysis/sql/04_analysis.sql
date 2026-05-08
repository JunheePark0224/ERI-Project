-- =====================================================
-- 04_analysis.sql
-- 유형별 심층 분석 (윈도우 함수 활용)
-- =====================================================

USE eri_project;

-- 4-1. 유형별 ERI/LTC 통계 요약
SELECT
    matrix_type,
    COUNT(*)                    AS cnt,
    ROUND(AVG(avg_eri), 2)     AS mean_eri,
    ROUND(MIN(avg_eri), 2)     AS min_eri,
    ROUND(MAX(avg_eri), 2)     AS max_eri,
    ROUND(AVG(avg_ltc), 4)     AS mean_ltc,
    ROUND(MIN(avg_ltc), 4)     AS min_ltc,
    ROUND(MAX(avg_ltc), 4)     AS max_ltc
FROM matrix
GROUP BY matrix_type
ORDER BY matrix_type;

-- 4-2. 유형 내 ERI 순위 (윈도우 함수: RANK)
SELECT
    matrix_type,
    region_key,
    sido_short,
    ROUND(avg_eri, 2) AS avg_eri,
    ROUND(avg_ltc, 4) AS avg_ltc,
    RANK() OVER (PARTITION BY matrix_type ORDER BY avg_eri DESC) AS eri_rank_in_type
FROM matrix
ORDER BY matrix_type, eri_rank_in_type;

-- 4-3. 연도별 ERI 변화율 (윈도우 함수: LAG)
CREATE TABLE eri_yearly_change AS
SELECT
    region_key,
    year,
    ROUND(AVG(eri_score), 2) AS yearly_avg_eri,
    ROUND(AVG(eri_score) - LAG(AVG(eri_score))
        OVER (PARTITION BY region_key ORDER BY year), 3) AS eri_change
FROM eri
GROUP BY region_key, year
ORDER BY region_key, year;

-- 확인 (60개 구 × 6년 = 360개)
SELECT COUNT(*) FROM eri_yearly_change;

-- 4-4. 도시별 유형 분포
SELECT
    sido_short,
    SUM(CASE WHEN matrix_type = 'A: 즉각개입'   THEN 1 ELSE 0 END) AS A_즉각개입,
    SUM(CASE WHEN matrix_type = 'B: 선제투자'   THEN 1 ELSE 0 END) AS B_선제투자,
    SUM(CASE WHEN matrix_type = 'C: 서비스확충' THEN 1 ELSE 0 END) AS C_서비스확충,
    SUM(CASE WHEN matrix_type = 'D: 안정지역'   THEN 1 ELSE 0 END) AS D_안정지역
FROM matrix
GROUP BY sido_short
ORDER BY sido_short;