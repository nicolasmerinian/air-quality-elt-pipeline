-- models/staging/stg_air_quality.sql
-- DuckDB lit directement tous les fichiers .parquet générés par Prefect

with source_data as (
    select * from read_parquet('../data/parquet/*.parquet')
)

select
    -- Horodatages
    "Date de début" as date_debut,
    "Date de fin" as date_fin,
    
    -- Localisation et station
    "Organisme" as organisme,
    "code zas" as code_zas,
    "Zas" as nom_zas,
    "code site" as code_site,
    "nom site" as nom_site,
    "type d'implantation" as type_implantation, -- Urbaine / Périurbaine / Rurale nationale / Rurale près des villes / Rurale régionale
    "type d'influence" as type_influence, -- Fond = pollution géénrale ambiante, Trafic = pollution liée au trafic routier, Industriel = pollution liée à une activité industrielle
    
    -- Mesure et polluant
    "Polluant" as polluant,
    "discriminant" as discriminant,
    "Réglementaire" as reglementaire,
    "type d'évaluation" as type_evaluation,
    "procédure de mesure" as procedure_mesure,
    "type de valeur" as type_valeur,
    
    -- Valeurs numériques
    "valeur" as valeur,
    "valeur brute" as valeur_brute,
    "unité de mesure" as unite_mesure,
    
    -- Métadonnées de validation LCSQA
    "taux de saisie" as taux_saisie,
    "couverture temporelle" as couverture_temporelle,
    "couverture de données" as couverture_donnees,
    "code qualité" as code_qualite, -- A = validé, N = non validé, R = rejeté / réexaminé (à vérifier)
    "validité" as validite -- 1 = valide, -1 = invalide, 4 = pré-validée

from source_data