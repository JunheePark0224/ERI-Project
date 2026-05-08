-- =====================================================
-- 01_setup.sql
-- 테이블 생성 및 데이터 로드
-- =====================================================

-- 스키마 생성
CREATE SCHEMA eri_project
DEFAULT CHARACTER SET utf8mb4
DEFAULT COLLATE utf8mb4_unicode_ci;

USE eri_project;

-- 테이블 생성
CREATE TABLE dim_region (
    region_key   VARCHAR(20) PRIMARY KEY,
    sido_name    VARCHAR(20),
    sido_short   VARCHAR(10),
    sigungu_name VARCHAR(20)
);

CREATE TABLE eri (
    region_key VARCHAR(20),
    year       INT,
    month      INT,
    eri_score  DOUBLE
);

CREATE TABLE ltc (
    region_key          VARCHAR(20),
    year                INT,
    month               INT,
    high_severity_ratio DOUBLE
);

-- 데이터 로드 (경로는 본인 환경에 맞게 수정)
-- 실행 전: clean_encoding.py 먼저 실행하여 clean_ 파일 생성 필요
-- clean_ 파일을 C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/ 에 복사 후 실행

LOAD DATA INFILE 'C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/clean_dim_region.csv'
INTO TABLE dim_region
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
ENCLOSED BY '"'
LINES TERMINATED BY '\r\n'
IGNORE 1 ROWS;

LOAD DATA INFILE 'C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/clean_eri_month_long.csv'
INTO TABLE eri
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
ENCLOSED BY '"'
LINES TERMINATED BY '\r\n'
IGNORE 1 ROWS;

LOAD DATA INFILE 'C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/clean_ltc_highseverity_month_long.csv'
INTO TABLE ltc
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
ENCLOSED BY '"'
LINES TERMINATED BY '\r\n'
IGNORE 1 ROWS;

-- 로드 확인
SELECT COUNT(*) AS dim_region_count FROM dim_region;  -- 60
SELECT COUNT(*) AS eri_count        FROM eri;          -- 4320
SELECT COUNT(*) AS ltc_count        FROM ltc;          -- 4320