-- =====================================================
-- 02_avg_panel.sql
-- 구별 2019~2024 전체 평균 ERI/LTC 산출
-- =====================================================

USE eri_project;

CREATE TABLE avg_panel AS
SELECT
    e.region_key,
    d.sido_short,
    d.sigungu_name,
    AVG(e.eri_score)               AS avg_eri,
    AVG(l.high_severity_ratio)     AS avg_ltc
FROM eri e
JOIN ltc l
    ON e.region_key = l.region_key
    AND e.year = l.year
    AND e.month = l.month
JOIN dim_region d
    ON e.region_key = d.region_key
GROUP BY e.region_key, d.sido_short, d.sigungu_name;

-- 전체 평균 확인 (매트릭스 분류 기준값)
SELECT
    AVG(avg_eri) AS mean_eri,
    AVG(avg_ltc) AS mean_ltc
FROM avg_panel;
-- 결과: mean_eri = 75.3577325208333 / mean_ltc = 0.33464330509259266

-- 결과 확인
SELECT * FROM avg_panel ORDER BY avg_eri DESC;