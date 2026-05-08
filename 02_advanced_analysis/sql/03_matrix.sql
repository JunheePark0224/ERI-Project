-- =====================================================
-- 03_matrix.sql
-- ERI × LTC 2차원 매트릭스 분류
-- 기준: 60개 구 전체 평균 (mean_eri=75.36 / mean_ltc=0.3346)
-- =====================================================

USE eri_project;

-- 전체 기간 평균 기준 매트릭스 분류
CREATE TABLE matrix AS
SELECT *,
    CASE
        WHEN avg_eri > 75.3577325208333 AND avg_ltc > 0.33464330509259266 THEN 'A: 즉각개입'
        WHEN avg_eri > 75.3577325208333 AND avg_ltc <= 0.33464330509259266 THEN 'B: 선제투자'
        WHEN avg_eri <= 75.3577325208333 AND avg_ltc > 0.33464330509259266 THEN 'C: 서비스확충'
        ELSE 'D: 안정지역'
    END AS matrix_type
FROM avg_panel;

-- 유형별 구 개수 확인
SELECT matrix_type, COUNT(*) AS cnt
FROM matrix
GROUP BY matrix_type
ORDER BY matrix_type;

-- 유형별 구 목록
SELECT
    matrix_type,
    region_key,
    sido_short,
    ROUND(avg_eri, 2) AS avg_eri,
    ROUND(avg_ltc, 4) AS avg_ltc
FROM matrix
ORDER BY matrix_type, avg_eri DESC;

-- 도시별 유형 분포
SELECT
    sido_short,
    SUM(CASE WHEN matrix_type = 'A: 즉각개입'   THEN 1 ELSE 0 END) AS A_즉각개입,
    SUM(CASE WHEN matrix_type = 'B: 선제투자'   THEN 1 ELSE 0 END) AS B_선제투자,
    SUM(CASE WHEN matrix_type = 'C: 서비스확충' THEN 1 ELSE 0 END) AS C_서비스확충,
    SUM(CASE WHEN matrix_type = 'D: 안정지역'   THEN 1 ELSE 0 END) AS D_안정지역
FROM matrix
GROUP BY sido_short
ORDER BY sido_short;

-- insight1 결과 export
SELECT * FROM matrix
INTO OUTFILE 'C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/insight1_matrix_classification.csv'
FIELDS TERMINATED BY ','
ENCLOSED BY '"'
LINES TERMINATED BY '\r\n';