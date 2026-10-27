/*
-- type_implantation
Urbaine
/ Périurbaine
/ Rurale nationale
/ Rurale près des villes
/ Rurale régionale
/ Non renseigné

-- type_influence
Fond = pollution générale ambiante,
Trafic = pollution liée au trafic routier,
Industriel = pollution liée à une activité industrielle, Non renseigné
*/

WITH staging AS (
    SELECT * FROM {{ ref('stg_air_quality') }}
),

cleaned AS (
    SELECT
        -- Horodatages
        date_debut,
        date_fin,
        cast(date_debut AS date) AS date_jour,

        -- Géographie & Station
        code_zas,
        coalesce(nom_zas, 'Non renseigné') AS nom_zas,
        code_site,
        coalesce(nom_site, 'Non renseigné') AS nom_site,
        --
        coalesce(type_implantation, 'Non renseigné') AS type_implantation,
        coalesce(type_influence, 'Non renseigné') AS type_influence,

        -- Mesure
        polluant,
        coalesce(discriminant, 'N/A') AS discriminant,
        valeur,
        unite_mesure,
        validite,
        code_qualite

    FROM staging
    WHERE
        -- 1. Exclure les valeurs non renseignées ou négatives (aberrations de calibration)
        valeur IS NOT null
        AND valeur >= 0

        -- 2. Conserver uniquement les données valides (1) ou pré-validées (4)
        AND validite IN (1, 4)

        -- 3. Exclure les données rejetées
        AND (code_qualite != 'R' OR code_qualite IS null)
)

-- Déduplication de sécurité sur la clé composite de mesure
SELECT DISTINCT
    date_debut,
    code_site,
    polluant,
    discriminant,
    nom_site,
    nom_zas,
    type_influence,
    valeur,
    unite_mesure
FROM cleaned
