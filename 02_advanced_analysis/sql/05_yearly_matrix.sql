-- =====================================================
-- 05_yearly_matrix.sql
-- 연도별 매트릭스 유형 분류
-- =====================================================

USE eri_project;

-- 연도별 구별 평균 ERI/LTC 산출 후 유형 분류
CREATE TABLE matrix_yearly AS
SELECT
    e.region_key,
    d.sido_short,
    e.year,
    AVG(e.eri_score)           AS avg_eri,
    AVG(l.high_severity_ratio) AS avg_ltc,
    CASE
        WHEN AVG(e.eri_score) > 75.3577325208333
         AND AVG(l.high_severity_ratio) > 0.33464330509259266 THEN 'A: 즉각개입'
        WHEN AVG(e.eri_score) > 75.3577325208333
         AND AVG(l.high_severity_ratio) <= 0.33464330509259266 THEN 'B: 선제투자'
        WHEN AVG(e.eri_score) <= 75.3577325208333
         AND AVG(l.high_severity_ratio) > 0.33464330509259266 THEN 'C: 서비스확충'
        ELSE 'D: 안정지역'
    END AS matrix_type
FROM eri e
JOIN ltc l
    ON e.region_key = l.region_key
    AND e.year = l.year
    AND e.month = l.month
JOIN dim_region d
    ON e.region_key = d.region_key
GROUP BY e.region_key, d.sido_short, e.year;

-- 확인 (60개 구 × 6년 = 360개)
SELECT COUNT(*) FROM matrix_yearly;