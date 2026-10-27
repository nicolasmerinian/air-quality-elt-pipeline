-- Ce test échoue si la requête retourne au moins une ligne,
-- cad si au moins une concentration moyenne journalière est négative (impossible)
SELECT
    date_mesure,
    code_site,
    polluant,
    concentration_moyenne
FROM {{ ref('mart_daily_pollution') }}
WHERE concentration_moyenne < 0
