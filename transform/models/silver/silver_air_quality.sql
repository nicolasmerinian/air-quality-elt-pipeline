with staging as (
    select * from {{ ref('stg_air_quality') }}
),

cleaned as (
    select
        -- Horodatages
        date_debut,
        date_fin,
        cast(date_debut as date) as date_jour,
        
        -- Géographie & Station
        code_zas,
        coalesce(nom_zas, 'Non renseigné') as nom_zas,
        code_site,
        coalesce(nom_site, 'Non renseigné') as nom_site,
        coalesce(type_implantation, 'Non renseigné') as type_implantation, -- Urbaine / Périurbaine / Rurale nationale / Rurale près des villes / Rurale régionale / Non renseigné
        coalesce(type_influence, 'Non renseigné') as type_influence, -- Fond = pollution générale ambiante, Trafic = pollution liée au trafic routier, Industriel = pollution liée à une activité industrielle, Non renseigné
    
        
        -- Mesure
        polluant,
        coalesce(discriminant, 'N/A') as discriminant,
        valeur,
        unite_mesure,
        validite,
        code_qualite

    from staging
    where
        -- 1. Exclure les valeurs non renseignées ou négatives (aberrations de calibration)
        valeur is not null
        and valeur >= 0

        -- 2. Conserver uniquement les données valides (1) ou pré-validées (4)
        and validite in (1, 4)

        -- 3. Exclure les données rejetées
        and (code_qualite != 'R' or code_qualite is null)
)

-- Déduplication de sécurité sur la clé composite de mesure
select distinct
    date_debut,
    code_site,
    polluant,
    discriminant,
    nom_site,
    nom_zas,
    type_influence,
    valeur,
    unite_mesure
from cleaned