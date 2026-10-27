-- Ce test échoue si la requête retourne au moins une ligne,
-- cad si au moins une concentration moyenne journalière est négative (impossible)
select
    date_mesure,
    code_site,
    polluant,
    concentration_moyenne
from {{ ref('mart_daily_pollution') }}
where concentration_moyenne < 0
