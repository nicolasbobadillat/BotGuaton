DELETE FROM fact_offers WHERE bank_id = 'falabella';

WITH raw_falabella AS (
    SELECT * FROM read_json_auto('{{JSON_BASE_PATH}}/falabella.json', columns={
        'title': 'VARCHAR',
        'active_days': 'VARCHAR[]',
        'discount_pct': 'VARCHAR',
        'discount_details': 'VARCHAR',
        'raw_text': 'VARCHAR',
        'url': 'VARCHAR',
        'card_types': 'VARCHAR[]',
        'address': 'VARCHAR',
        'steps': 'VARCHAR',
        'location_details': 'STRUCT(location VARCHAR, days VARCHAR)[]',
        'location': 'VARCHAR',
        'validity': 'VARCHAR',
        'category': 'VARCHAR'
    })
),
base_falabella AS (
    SELECT
        title, active_days, discount_pct, discount_details, raw_text, url, card_types, address, steps,
        CASE
            WHEN location_details IS NULL THEN NULL
            ELSE list_filter(
                location_details,
                x -> NOT regexp_matches(
                    lower(strip_accents(coalesce(CAST(x['location'] AS VARCHAR), ''))),
                    '(acumulable|exclusivo presencial|exclusivamente presencial|solo presencial|valido para compras|valido solo para|no aplica para|pide online|has tu reserva|haz tu reserva|excluye promociones|pagando con tu cmr)'
                )
            )
        END as location_details,
        location, validity, category
    FROM raw_falabella
),
exploded_falabella AS (
    -- 1. Multi-Location Offers (Structured location_details)
    SELECT 
        CASE 
            WHEN url ILIKE '%/enigma%' THEN 'Enigma' 
            WHEN url ILIKE '%/biergarten-tropera-frutillar%' THEN 'Biergarten Tropera Frutillar' 
            WHEN url ILIKE '%/barros-negros%' THEN 'Barros Negros' 
            WHEN length(trim(regexp_replace(title, '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))) > 0 THEN
                trim(regexp_replace(title, '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))
            WHEN length(trim(title)) < 3 THEN
                replace(regexp_extract(url, '/detalle/([^/?]+)', 1), '-', ' ')
            ELSE title 
        END as title, active_days, discount_pct, discount_details, raw_text, url, card_types, address, steps, validity,
        trim(resolved_loc) as location,
        CASE WHEN is_days_val THEN raw_days_val ELSE NULL END as day_code_raw,
        unnest(CASE WHEN is_days_val THEN [NULL] WHEN len(active_days)=0 THEN CAST([NULL] AS VARCHAR[]) ELSE active_days END) as day_code_fallback,
        true as is_multi
    FROM (
        SELECT
            *,
            unnest(
                CASE
                    WHEN NOT is_days_val AND raw_days_val IS NOT NULL AND length(trim(raw_days_val)) > 3
                        THEN string_split(regexp_replace(raw_days_val, '(?i)\s+y\s+', ' | ', 'g'), ' | ')
                    ELSE [raw_loc_val]
                END
            ) as resolved_loc
        FROM (
            SELECT
                *,
                CAST(loc_struct['location'] as VARCHAR) as raw_loc_val,
                CAST(loc_struct['days'] as VARCHAR) as raw_days_val,
                coalesce(
                    regexp_matches(lower(CAST(loc_struct['days'] as VARCHAR)), 'lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bado|domingo|todos los|d[íi]a|fin de semana'),
                    false
                ) as is_days_val
            FROM (
                SELECT *, unnest(location_details) as loc_struct
                FROM base_falabella
                WHERE location_details IS NOT NULL
                  AND len(location_details) > 0
                  AND CAST(location_details[1]['location'] as VARCHAR) NOT ILIKE '%Excluye%'
            ) t1_raw
        ) t1_parsed
    ) t1
    WHERE trim(resolved_loc) NOT ILIKE '%Todos los%'
      AND NOT regexp_matches(lower(strip_accents(trim(resolved_loc))), '^(de\s+)?(todos\s+los\s+)?(lunes|martes|miercoles|jueves|viernes|sabado|domingo)(\s+(a|y)\s+(lunes|martes|miercoles|jueves|viernes|sabado|domingo))?$')
      AND NOT regexp_matches(lower(strip_accents(trim(resolved_loc))), '(acumulable|exclusivo presencial|exclusivamente presencial|solo presencial|valido para compras|valido solo para|no aplica para|pide online|has tu reserva|haz tu reserva|excluye promociones|pagando con tu cmr)')
    UNION ALL
    -- 2. Multi-Location Offers (Split Address by " y ")
    SELECT 
        CASE 
            WHEN url ILIKE '%/enigma%' THEN 'Enigma' 
            WHEN url ILIKE '%/biergarten-tropera-frutillar%' THEN 'Biergarten Tropera Frutillar' 
            WHEN url ILIKE '%/barros-negros%' THEN 'Barros Negros' 
            WHEN length(trim(regexp_replace(title, '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))) > 0 THEN
                trim(regexp_replace(title, '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))
            WHEN length(trim(title)) < 3 THEN
                replace(regexp_extract(url, '/detalle/([^/?]+)', 1), '-', ' ')
            ELSE title 
        END as title, active_days, discount_pct, discount_details, raw_text, url, card_types, address, steps, validity, trim(split_loc) as location, NULL as day_code_raw, unnest(CASE WHEN len(active_days)=0 THEN CAST([NULL] AS VARCHAR[]) ELSE active_days END) as day_code_fallback, true as is_multi
    FROM (SELECT *, unnest(string_split(regexp_replace(address, '(?i) y ', ' | '), ' | ')) as split_loc FROM base_falabella WHERE address LIKE '% y %' OR address LIKE '% / %') t2
    UNION ALL
    -- 3. Multi-Location Offers (Raw Text Extraction)
    SELECT 
        CASE 
            WHEN url ILIKE '%/enigma%' THEN 'Enigma' 
            WHEN url ILIKE '%/biergarten-tropera-frutillar%' THEN 'Biergarten Tropera Frutillar' 
            WHEN url ILIKE '%/barros-negros%' THEN 'Barros Negros' 
            WHEN length(trim(regexp_replace(title, '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))) > 0 THEN
                trim(regexp_replace(title, '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))
            WHEN length(trim(title)) < 3 THEN
                replace(regexp_extract(url, '/detalle/([^/?]+)', 1), '-', ' ')
            ELSE title 
        END as title, active_days, discount_pct, discount_details, raw_text, url, card_types, address, steps, validity, trim(split_loc) as location, NULL as day_code_raw, unnest(CASE WHEN len(active_days)=0 THEN CAST([NULL] AS VARCHAR[]) ELSE active_days END) as day_code_fallback, true as is_multi
    FROM (SELECT *, unnest(string_split(regexp_extract(raw_text, '(?is)Locales:(.*?)Condiciones:', 1), chr(10))) as split_loc FROM base_falabella WHERE (location_details IS NULL OR len(location_details) = 0 OR CAST(location_details[1]['location'] as VARCHAR) ILIKE '%Excluye%') AND raw_text ILIKE '%Locales:%' AND address NOT LIKE '% y %') t3 WHERE length(trim(split_loc)) > 5 AND trim(split_loc) NOT ILIKE '%Todos los%' AND NOT regexp_matches(lower(strip_accents(trim(split_loc))), '^(de\s+)?(todos\s+los\s+)?(lunes|martes|miercoles|jueves|viernes|sabado|domingo)(\s+(a|y)\s+(lunes|martes|miercoles|jueves|viernes|sabado|domingo))?$')
    UNION ALL
    -- 4. Single Location Offers
    SELECT 
        CASE 
            WHEN url ILIKE '%/enigma%' THEN 'Enigma' 
            WHEN url ILIKE '%/biergarten-tropera-frutillar%' THEN 'Biergarten Tropera Frutillar' 
            WHEN url ILIKE '%/barros-negros%' THEN 'Barros Negros' 
            WHEN length(trim(regexp_replace(title, '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))) > 0 THEN
                trim(regexp_replace(title, '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))
            WHEN length(trim(title)) < 3 THEN
                replace(regexp_extract(url, '/detalle/([^/?]+)', 1), '-', ' ')
            ELSE title 
        END as title, active_days, discount_pct, discount_details, raw_text, url, card_types, address, steps, validity, location, NULL as day_code_raw, unnest(CASE WHEN len(active_days)=0 THEN CAST([NULL] AS VARCHAR[]) ELSE active_days END) as day_code_fallback, false as is_multi
    FROM base_falabella WHERE (location_details IS NULL OR len(location_details) = 0 OR CAST(location_details[1]['location'] as VARCHAR) ILIKE '%Excluye%') AND raw_text NOT ILIKE '%Locales:%' AND (address NOT LIKE '% y %' AND address NOT LIKE '% / %')
),
processed_falabella AS (
    SELECT 
        *,
        md5(upper(trim(regexp_replace(strip_accents(regexp_replace(regexp_replace(regexp_replace(title, '^Disfruta de tu beneficio en ', '', 'i'), '\s*-\s*Descuento.*| - \d+% dcto', '', 'i'), '^Restaurant(e)?\s+|\s+Restaurant(e)?$|^Pasteleria\s+|\s+Pasteleria$|^Heladeria\s+|\s+Heladeria$', '', 'i')), '[^a-zA-Z0-9]', '', 'g')))) as calculated_restaurant_id,
        COALESCE(
            CAST(NULLIF(regexp_extract(coalesce(discount_pct, ''), '(\d+)', 1), '') AS INTEGER),
            CAST(NULLIF(regexp_extract(coalesce(discount_details, ''), '(\d{1,2})\s*%', 1), '') AS INTEGER),
            CAST(NULLIF(regexp_extract(coalesce(steps, ''), '(\d{1,2})\s*%', 1), '') AS INTEGER),
            CAST(NULLIF(regexp_extract(split_part(coalesce(raw_text, ''), 'Conoce todos nuestros beneficios', 1), '(\d{1,2})\s*%', 1), '') AS INTEGER)
        ) as calculated_discount_pct,
        -- discount_cap: robust regex on raw_text
        CASE
            WHEN strip_accents(raw_text) ILIKE '%sin tope%' 
                 OR strip_accents(raw_text) ILIKE '%sin topes%' 
                 OR strip_accents(raw_text) ILIKE '%sin tope maximo%' 
            THEN NULL
            ELSE CAST(NULLIF(regexp_replace(
                regexp_extract(strip_accents(raw_text), '(?i)(?:tope|hasta|maximo)[^$]*?\$([\d\.]+)', 1),
                '\.', '', 'g'
            ), '') AS INTEGER)
        END as calculated_cap,
        -- Parsing expiration_date from Spanish text (e.g., "28 de febrero de 2026")
        CASE 
            WHEN regexp_matches(validity, '(?i)\d+\s+de\s+[a-z]+\s+de\s+\d+') THEN
                CAST(
                    regexp_extract(validity, '(?i)(\d+)\s+de\s+([a-z]+)\s+de\s+(\d+)', 3) || '-' ||
                    CASE lower(strip_accents(regexp_extract(validity, '(?i)(\d+)\s+de\s+([a-z]+)\s+de\s+(\d+)', 2)))
                        WHEN 'enero' THEN '01'
                        WHEN 'febrero' THEN '02'
                        WHEN 'marzo' THEN '03'
                        WHEN 'abril' THEN '04'
                        WHEN 'mayo' THEN '05'
                        WHEN 'junio' THEN '06'
                        WHEN 'julio' THEN '07'
                        WHEN 'agosto' THEN '08'
                        WHEN 'septiembre' THEN '09'
                        WHEN 'octubre' THEN '10'
                        WHEN 'noviembre' THEN '11'
                        WHEN 'diciembre' THEN '12'
                    END || '-' ||
                    LPAD(regexp_extract(validity, '(?i)(\d+)\s+de\s+([a-z]+)\s+de\s+(\d+)', 1), 2, '0')
                AS DATE)
            ELSE NULL
        END as calculated_expiration_date,
        CASE WHEN day_code_fallback = 'LU' THEN 'Lunes' WHEN day_code_fallback = 'MA' THEN 'Martes' WHEN day_code_fallback = 'MI' THEN 'Miércoles' WHEN day_code_fallback = 'JU' THEN 'Jueves' WHEN day_code_fallback = 'VI' THEN 'Viernes' WHEN day_code_fallback = 'SA' THEN 'Sábado' WHEN day_code_fallback = 'DO' THEN 'Domingo' WHEN day_code_raw IS NOT NULL AND day_code_raw != '' THEN day_code_raw WHEN len(active_days)>0 THEN active_days[1] ELSE 'Todos los días' END as computed_valid_days
    FROM exploded_falabella
)
INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, expiration_date, conditions, valid_month, source_url, image_url, address, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
SELECT 
    md5(concat('falabella', title, coalesce(discount_pct, ''), coalesce(cast(card_types as varchar), ''), coalesce(day_code_fallback, ''), coalesce(location, ''), coalesce(address, ''))) as offer_id,
    calculated_restaurant_id,
    'falabella' as bank_id,
    CASE 
        WHEN cast(card_types as varchar) LIKE '%CMR Mastercard,%' THEN 'falabella_cmr' 
        WHEN cast(card_types as varchar) LIKE '%Elite%' THEN 'falabella_elite' 
        WHEN cast(card_types as varchar) LIKE '%Banco Falabella%' THEN 'falabella_cmr' 
        -- Fallback: infer from steps/conditions text when card_types is empty
        WHEN lower(coalesce(steps, '')) ILIKE '%elite%' AND lower(coalesce(steps, '')) NOT ILIKE '%cmr%' THEN 'falabella_elite'
        ELSE 'falabella_cmr' 
    END as card_type_id,
    COALESCE(
        CASE
            WHEN regexp_matches(upper(strip_accents(title)), '(MCDONALD|MCCOMBODELMES|KFC|JUAN MAESTRO|CHINA WOK|WENDY|DOMINO|DUNKIN|SUSHI BLUES|VOLKA|YOGEN FRUZ|MELT|BURGER KING|DOGGIS|PAPA JOHN|PIZZA HUT|SUBWAY|TARRAGONA|LITTLE CAESAR|LE VICE|MAMUT|TOMMY\s*BEANS|JUAN VALDEZ|LOVDO|COPPELIA|MR\.?\s*PRETZEL|BOOST|BIANCOLATTE)') THEN 'all'
            WHEN NOT is_multi AND regexp_matches(coalesce(location, ''), ',\s*([4-9]|\d{2,})\+') THEN 'all'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, address, title))), 'ANTOFAGASTA') THEN 'anto'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, address, title))), 'VINA') THEN 'vina'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, address, title))), 'VALPARAISO') THEN 'valp'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, address, title))), 'OSORNO') THEN 'osor'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, address, title))), 'RANCAGUA') THEN 'ranc'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, address, title))), 'CONCON') THEN 'conc'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, address, title))), 'TEMUCO') THEN 'temu'
            WHEN is_multi AND regexp_matches(upper(strip_accents(coalesce(location, ''))), 'PASEO QUILIN|QUILIN') THEN 'pena'
            WHEN is_multi AND regexp_matches(upper(strip_accents(coalesce(location, ''))), '(?:LO[S]?\s+)?DOMINICOS') THEN 'mdom'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, '') || ' ' || coalesce(address, '') || ' ' || coalesce(steps, ''))), 'BARRIO ITALIA') THEN 'prov'
            WHEN regexp_matches(upper(strip_accents(coalesce(location, '') || ' ' || coalesce(address, '') || ' ' || coalesce(steps, ''))), 'RAUL LABBE') THEN 'lbar'
        END,
        CASE
            WHEN is_multi THEN (
                SELECT dl.location_id FROM dim_locations dl
                WHERE regexp_replace(strip_accents(coalesce(location, '')), '(?i)pedro de valdivia', '', 'g') ILIKE '%' || strip_accents(dl.commune) || '%'
                   OR (length(trim(coalesce(location, ''))) > 3 AND strip_accents(dl.commune) ILIKE '%' || strip_accents(coalesce(location, '')) || '%')
                ORDER BY CASE WHEN dl.location_id = 'stgo' THEN 1 ELSE 0 END ASC, length(dl.commune) DESC, CASE WHEN dl.location_id = 'brio' THEN 0 ELSE 1 END ASC
                LIMIT 1
            )
            ELSE NULL
        END,
        (
            SELECT dl.location_id FROM dim_locations dl
            WHERE regexp_replace(strip_accents(coalesce(address, '') || ' ' || coalesce(steps, '') || ' ' || coalesce(title, '')), '(?i)pedro de valdivia', '', 'g') ILIKE '%' || strip_accents(dl.commune) || '%'
            ORDER BY CASE WHEN dl.location_id = 'stgo' THEN 1 ELSE 0 END ASC, length(dl.commune) DESC, CASE WHEN dl.location_id = 'brio' THEN 0 ELSE 1 END ASC
            LIMIT 1
        ),
        CASE
            WHEN location ILIKE '%Metropolitana%' THEN 'stgo'
            WHEN location ILIKE '%Valparaíso%' THEN 'valp'
            WHEN location ILIKE '%Antofagasta%' THEN 'anto'
            WHEN location ILIKE '%Concepción%' OR location ILIKE '%Biobío%' THEN 'conp'
            WHEN location ILIKE '%Araucanía%' THEN 'temu'
            WHEN location ILIKE '%Los Ríos%' THEN 'vald'
            WHEN location ILIKE '%Los Lagos%' THEN 'pmon'
            WHEN location ILIKE '%O''Higgins%' THEN 'ranc'
            WHEN location ILIKE '%Maule%' THEN 'talm'
            WHEN location ILIKE '%Coquimbo%' THEN 'sere'
            ELSE 'stgo'
        END
    ) as location_id,
    computed_valid_days as valid_days,
    calculated_discount_pct as discount_pct,
    calculated_cap as discount_cap,
    CASE WHEN strip_accents(raw_text) ILIKE '%sin tope%' OR strip_accents(raw_text) ILIKE '%sin topes%' OR strip_accents(raw_text) ILIKE '%sin tope maximo%' THEN TRUE WHEN calculated_cap IS NOT NULL THEN FALSE ELSE NULL END as discount_cap_is_unlimited,
    calculated_expiration_date as expiration_date,
    split_part(raw_text, 'Conoce todos nuestros beneficios aquí', 1) as conditions,
    strftime(current_timestamp, '%B') as valid_month,
    url as source_url,
    NULL as image_url,
    CASE 
        WHEN title ILIKE '%Mamut%' THEN 'Todos los locales' 
        WHEN location IS NOT NULL AND is_multi THEN coalesce(location, address)
        ELSE address 
    END as address,
    current_timestamp as scraped_at,
    regexp_matches(lower(strip_accents(computed_valid_days)), '(lunes|todos los d|lunes a martes|lunes a miercoles|lunes a jueves|lunes a viernes|lunes a sabado|lunes a domingo)') as d_lunes,
    regexp_matches(lower(strip_accents(computed_valid_days)), '(martes|todos los d|lunes a martes|lunes a miercoles|lunes a jueves|lunes a viernes|lunes a sabado|lunes a domingo|martes a miercoles|martes a jueves|martes a viernes|martes a sabado|martes a domingo)') as d_martes,
    regexp_matches(lower(strip_accents(computed_valid_days)), '(miercoles|todos los d|lunes a miercoles|lunes a jueves|lunes a viernes|lunes a sabado|lunes a domingo|martes a miercoles|martes a jueves|martes a viernes|martes a sabado|martes a domingo|miercoles a jueves|miercoles a viernes|miercoles a sabado|miercoles a domingo)') as d_miercoles,
    regexp_matches(lower(strip_accents(computed_valid_days)), '(jueves|todos los d|lunes a jueves|lunes a viernes|lunes a sabado|lunes a domingo|martes a jueves|martes a viernes|martes a sabado|martes a domingo|miercoles a jueves|miercoles a viernes|miercoles a sabado|miercoles a domingo|jueves a viernes|jueves a sabado|jueves a domingo)') as d_jueves,
    regexp_matches(lower(strip_accents(computed_valid_days)), '(viernes|todos los d|lunes a viernes|lunes a sabado|lunes a domingo|martes a viernes|martes a sabado|martes a domingo|miercoles a viernes|miercoles a sabado|miercoles a domingo|jueves a viernes|jueves a sabado|jueves a domingo|viernes a sabado|viernes a domingo)') as d_viernes,
    regexp_matches(lower(strip_accents(computed_valid_days)), '(sabado|todos los d|lunes a sabado|lunes a domingo|martes a sabado|martes a domingo|miercoles a sabado|miercoles a domingo|jueves a sabado|jueves a domingo|viernes a sabado|viernes a domingo|sabado a domingo)') as d_sabado,
    regexp_matches(lower(strip_accents(computed_valid_days)), '(domingo|todos los d|lunes a domingo|martes a domingo|miercoles a domingo|jueves a domingo|viernes a domingo|sabado a domingo)') as d_domingo
FROM processed_falabella
WHERE calculated_discount_pct > 0
  AND title NOT ILIKE '%Especial Verano%' AND title NOT ILIKE '%Especial Invierno%' AND title NOT ILIKE '%Experiencia Verano%'
  AND title NOT ILIKE '%ecook%'
  AND title NOT ILIKE '%Paga tu pasaje%'
  AND url NOT ILIKE '%/ktm%'
  AND url NOT ILIKE '%/thermomix%'
  AND url NOT ILIKE '%/mumbai%'
  AND url NOT ILIKE '%/carvuk%'
  AND url NOT ILIKE '%/uno-salud%'
  AND url NOT ILIKE '%/clinica-%'
  AND url NOT ILIKE '%/sana-salud%'
  AND url NOT ILIKE '%/centro-de-salud%'
  AND url NOT ILIKE '%/viajes-falabella%'
  AND url NOT ILIKE '%/automotriz%'
  AND title NOT ILIKE '%Cuponera%'
  AND url NOT ILIKE '%cuponera%'
  AND url NOT ILIKE '%club-de-restaurantes%'
  AND url NOT ILIKE '%martes-de-dulzura%'
ON CONFLICT (offer_id) DO NOTHING;

-- Fix day booleans: recalculate from stored valid_days to avoid CTE evaluation inconsistencies
UPDATE fact_offers SET
    d_lunes = regexp_matches(lower(strip_accents(valid_days)), '(lunes|todos los d|lunes a martes|lunes a miercoles|lunes a jueves|lunes a viernes|lunes a sabado|lunes a domingo)'),
    d_martes = regexp_matches(lower(strip_accents(valid_days)), '(martes|todos los d|lunes a martes|lunes a miercoles|lunes a jueves|lunes a viernes|lunes a sabado|lunes a domingo|martes a miercoles|martes a jueves|martes a viernes|martes a sabado|martes a domingo)'),
    d_miercoles = regexp_matches(lower(strip_accents(valid_days)), '(miercoles|todos los d|lunes a miercoles|lunes a jueves|lunes a viernes|lunes a sabado|lunes a domingo|martes a miercoles|martes a jueves|martes a viernes|martes a sabado|martes a domingo|miercoles a jueves|miercoles a viernes|miercoles a sabado|miercoles a domingo)'),
    d_jueves = regexp_matches(lower(strip_accents(valid_days)), '(jueves|todos los d|lunes a jueves|lunes a viernes|lunes a sabado|lunes a domingo|martes a jueves|martes a viernes|martes a sabado|martes a domingo|miercoles a jueves|miercoles a viernes|miercoles a sabado|miercoles a domingo|jueves a viernes|jueves a sabado|jueves a domingo)'),
    d_viernes = regexp_matches(lower(strip_accents(valid_days)), '(viernes|todos los d|lunes a viernes|lunes a sabado|lunes a domingo|martes a viernes|martes a sabado|martes a domingo|miercoles a viernes|miercoles a sabado|miercoles a domingo|jueves a viernes|jueves a sabado|jueves a domingo|viernes a sabado|viernes a domingo)'),
    d_sabado = regexp_matches(lower(strip_accents(valid_days)), '(sabado|todos los d|lunes a sabado|lunes a domingo|martes a sabado|martes a domingo|miercoles a sabado|miercoles a domingo|jueves a sabado|jueves a domingo|viernes a sabado|viernes a domingo|sabado a domingo)'),
    d_domingo = regexp_matches(lower(strip_accents(valid_days)), '(domingo|todos los d|lunes a domingo|martes a domingo|miercoles a domingo|jueves a domingo|viernes a domingo|sabado a domingo)')
WHERE bank_id = 'falabella';


