-- Question métier :
-- Quelle est la pollution journalière moyenne et maximale par station et par polluant ?

/*
-- type_influence
Fond = pollution générale ambiante,
Trafic = pollution liée au trafic routier,
Industriel = pollution liée à une activité industrielle, Non renseigné
*/

WITH silver AS (
    SELECT * FROM {{ ref('silver_air_quality') }}
)

SELECT
    cast(date_debut AS date) AS date_mesure,
    code_site,
    nom_site,
    nom_zas,
    type_influence,
    polluant,
    unite_mesure,

    -- Indicateurs d'agrégation journaliers
    round(avg(valeur), 2) AS concentration_moyenne,
    round(max(valeur), 2) AS concentration_max,
    count(*) AS nombre_mesures_horaires

FROM silver
GROUP BY
    1, 2, 3, 4, 5, 6, 7
