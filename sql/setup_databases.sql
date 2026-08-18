-- STEP 2: MySQL Setup Script
-- Run this script in MySQL 8.0+ to initialize target databases/schemas

CREATE DATABASE IF NOT EXISTS olist_raw;
CREATE DATABASE IF NOT EXISTS olist_staging;
CREATE DATABASE IF NOT EXISTS olist_marts;
CREATE DATABASE IF NOT EXISTS olist_analytics;

-- Verify database creation
SHOW DATABASES LIKE 'olist_%';
