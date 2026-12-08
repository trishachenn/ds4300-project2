SELECT
    region,
    COUNT(DISTINCT country_code) AS country_count,
    ROUND(AVG(gdp_per_capita), 2) AS avg_gdp_per_capita,
    ROUND(AVG(hdi), 3) AS avg_hdi,
    ROUND(CORR(gdp_per_capita, hdi), 3) AS gdp_hdi_correlation
FROM gold.gdp_hdi_analysis
WHERE year = 2023
GROUP BY region
ORDER BY avg_gdp_per_capita DESC;