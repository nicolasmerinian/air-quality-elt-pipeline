-- models/staging/stg_air_quality.sql
-- DuckDB lit directement tous les fichiers .parquet générés par Prefect

/*
-- type_influence
Fond = pollution générale ambiante,
Trafic = pollution liée au trafic routier,
Industriel = pollution liée à une activité industrielle, Non renseigné

-- type_implantation
Urbaine / Périurbaine / Rurale nationale / Rurale près des villes / Rurale régionale

-- code_qualite
A = validé,
N = non validé,
R = rejeté

-- validite
1 = valide,
-1 = invalide,
4 = pré-validée
*/


-- models/staging/stg_air_quality.sql

WITH source_data AS (
    SELECT * FROM read_parquet("{{ var('data_dir') }}/parquet/*.parquet")
)

SELECT
    -- Horodatages
    try_cast("Date de début" AS TIMESTAMP) AS date_debut,
    try_cast("Date de fin" AS TIMESTAMP) AS date_fin,

    -- Localisation et station
    "Organisme" AS organisme,
    "code zas" AS code_zas,
    "Zas" AS nom_zas,
    "code site" AS code_site,
    "nom site" AS nom_site,
    "type d'implantation" AS type_implantation,
    "type d'influence" AS type_influence,

    -- Mesure et polluant
    "Polluant" AS polluant,
    "discriminant" AS discriminant,
    "Réglementaire" AS reglementaire,
    "type d'évaluation" AS type_evaluation,
    "procédure de mesure" AS procedure_mesure,
    "type de valeur" AS type_valeur,

    -- Valeurs numériques (castées en DOUBLE pour permettre les comparaisons >= 0)
    try_cast("valeur" AS DOUBLE) AS valeur,
    try_cast("valeur brute" AS DOUBLE) AS valeur_brute,
    "unité de mesure" AS unite_mesure,

    -- Métadonnées de validation LCSQA
    try_cast("taux de saisie" AS DOUBLE) AS taux_saisie,
    try_cast("couverture temporelle" AS DOUBLE) AS couverture_temporelle,
    try_cast("couverture de données" AS DOUBLE) AS couverture_donnees,
    "code qualité" AS code_qualite,
    try_cast("validité" AS INTEGER) AS validite

FROM source_data
