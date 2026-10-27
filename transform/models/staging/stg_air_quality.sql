-- models/staging/stg_air_quality.sql
-- DuckDB lit directement tous les fichiers .parquet générés par Prefect

/*
-- type_influence
Fond = pollution générale ambiante,
Trafic = pollution liée au trafic routier,
Industriel = pollution liée à une activité industrielle, Non renseigné
*/

WITH source_data AS (
    SELECT * FROM read_parquet('../data/parquet/*.parquet')
)

SELECT
    -- Horodatages
    'Date de début' AS date_debut,
    'Date de fin' AS date_fin,

    -- Localisation et station
    'Organisme' AS organisme,
    'code zas' AS code_zas,
    'Zas' AS nom_zas,
    'code site' AS code_site,
    'nom site' AS nom_site,
    -- Urbaine / Périurbaine / Rurale nationale / Rurale près des villes / Rurale régionale
    "type d'implantation" AS type_implantation,
    "type d'influence" AS type_influence,

    -- Mesure et polluant
    'Polluant' AS polluant,
    'discriminant' AS discriminant,
    'Réglementaire' AS reglementaire,
    "type d'évaluation" AS type_evaluation,
    'procédure de mesure' AS procedure_mesure,
    'type de valeur' AS type_valeur,

    -- Valeurs numériques
    'valeur' AS valeur,
    'valeur brute' AS valeur_brute,
    'unité de mesure' AS unite_mesure,

    -- Métadonnées de validation LCSQA
    'taux de saisie' AS taux_saisie,
    'couverture temporelle' AS couverture_temporelle,
    'couverture de données' AS couverture_donnees,
    'code qualité' AS code_qualite, -- A = validé, N = non validé, R = rejeté / réexaminé (à vérifier)
    'validité' AS validite -- 1 = valide, -1 = invalide, 4 = pré-validée

FROM source_data
