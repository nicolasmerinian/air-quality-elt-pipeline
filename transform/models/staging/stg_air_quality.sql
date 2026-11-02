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
    SELECT *
    -- En local, dbt s'exécute dans transform/,
    -- donc le repli par défaut est ../data/parquet/*.parquet
    FROM read_parquet('{{ env_var("PARQUET_DIR", "../data/parquet") }}/*.parquet')
)

SELECT
    -- Horodatages
    try_cast("Date de début" AS TIMESTAMP) AS date_debut,
    try_cast("Date de fin" AS TIMESTAMP) AS date_fin,

    -- Localisation et station
    cast("Organisme" AS VARCHAR) AS organisme,
    cast("code zas" AS VARCHAR) AS code_zas,
    cast("Zas" AS VARCHAR) AS nom_zas,
    cast("code site" AS VARCHAR) AS code_site,
    cast("nom site" AS VARCHAR) AS nom_site,
    cast("type d'implantation" AS VARCHAR) AS type_implantation,
    cast("type d'influence" AS VARCHAR) AS type_influence,

    -- Mesure et polluant
    cast("Polluant" AS VARCHAR) AS polluant,
    cast("discriminant" AS VARCHAR) AS discriminant,
    cast("Réglementaire" AS VARCHAR) AS reglementaire,
    cast("type d'évaluation" AS VARCHAR) AS type_evaluation,
    cast("procédure de mesure" AS VARCHAR) AS procedure_mesure,
    cast("type de valeur" AS VARCHAR) AS type_valeur,

    -- Valeurs numériques (castées en DOUBLE pour permettre les comparaisons >= 0)
    try_cast("valeur" AS DOUBLE) AS valeur,
    try_cast("valeur brute" AS DOUBLE) AS valeur_brute,
    cast("unité de mesure" AS VARCHAR) AS unite_mesure,

    -- Métadonnées de validation LCSQA
    try_cast("taux de saisie" AS DOUBLE) AS taux_saisie,
    try_cast("couverture temporelle" AS DOUBLE) AS couverture_temporelle,
    try_cast("couverture de données" AS DOUBLE) AS couverture_donnees,
    cast("code qualité" AS VARCHAR) AS code_qualite,
    try_cast("validité" AS INTEGER) AS validite

FROM source_data
