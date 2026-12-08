SELECT
    country_code,
    country_name,
    region,
    ROUND(gdp_per_capita, 2) AS gdp_per_capita,
    ROUND(hdi, 3) AS hdi
FROM gold.gdp_hdi_analysis
WHERE year = 2023
    AND hdi >= 0.800
    AND gdp_per_capita < (
        SELECT AVG(gdp_per_capita)
        FROM gold.gdp_hdi_analysis
        WHERE year = 2023
    )
ORDER BY hdi DESC, gdp_per_capita ASC;