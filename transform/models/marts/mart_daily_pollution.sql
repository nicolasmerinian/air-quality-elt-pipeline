-- Question métier : 
-- Quelle est la pollution journalière moyenne et maximale par station et par polluant ?

with silver as (
    select * from {{ ref('silver_air_quality') }}
)

select
    cast(date_debut as date) as date_mesure,
    code_site,
    nom_site,
    nom_zas,
    type_influence, -- Fond = pollution générale ambiante, Trafic = pollution liée au trafic routier, Industriel = pollution liée à une activité industrielle, Non renseigné
    polluant,
    unite_mesure,

    -- Indicateurs d'agrégation journaliers
    round(avg(valeur), 2) as concentration_moyenne,
    round(max(valeur), 2) as concentration_max,
    count(*) as nombre_mesures_horaires

from silver
group by
    1, 2, 3, 4, 5, 6, 7