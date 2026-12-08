SELECT
    region,
    year,
    country_count,
    ROUND(avg_internet_usage, 2) AS avg_internet_usage,
    ROUND(avg_hdi, 3) AS avg_hdi
FROM gold.regional_internet_hdi
WHERE year = 2023
ORDER BY avg_internet_usage ASC;