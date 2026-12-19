DELETE FROM fact_offers WHERE bank_id = 'bancoestado';

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, conditions, valid_month, expiration_date, source_url, image_url, address, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo, online)
WITH raw_be AS (
    SELECT 
        json_extract_string(row_to_json(t), '$.bank') as bank,
        CASE
            WHEN lower(trim(json_extract_string(row_to_json(t), '$.title'))) = 'dynos restaurant bar' THEN 'Dynos'
            ELSE json_extract_string(row_to_json(t), '$.title')
        END as title,
        json_extract_string(row_to_json(t), '$.discount_text') as discount_text,
        json_extract_string(row_to_json(t), '$.validity') as validity,
        json_extract_string(row_to_json(t), '$.location') as location,
        json_extract_string(row_to_json(t), '$.url') as url,
        json_extract_string(row_to_json(t), '$.image_url') as image_url,
        json_extract_string(row_to_json(t), '$.scraped_at') as scraped_at,
        json_extract_string(row_to_json(t), '$.discount_cap') as discount_cap,
        json_extract_string(row_to_json(t), '$.expiration_date') as json_expiration_date
    FROM read_json_auto('{{JSON_BASE_PATH}}/bancoestado.json') t
),
exploded_be AS (
    SELECT 
        bank, title, discount_text, validity, location, url, image_url, scraped_at, discount_cap, json_expiration_date,
        unnest(
            CASE 
                WHEN title ILIKE '%Juan Maestro%' OR title ILIKE '%Doggis%' OR title ILIKE '%Dominos Pizza%' OR title ILIKE '%Barrio Chicken%' THEN ['Martes']
                WHEN title ILIKE '%Papa John%' THEN ['Domingo']
                -- Manejo de exclusiones (excepto ...)
                WHEN lower(strip_accents(validity)) LIKE '%excepto jue-vie%' THEN ['Lunes', 'Martes', 'Miércoles', 'Sábado', 'Domingo']
                WHEN lower(strip_accents(validity)) LIKE '%excepto mar-mie%' THEN ['Lunes', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
                WHEN lower(strip_accents(validity)) LIKE '%excepto mie-jue%' THEN ['Lunes', 'Martes', 'Viernes', 'Sábado', 'Domingo']
                WHEN lower(strip_accents(validity)) LIKE '%excepto jueves%' THEN ['Lunes', 'Martes', 'Miércoles', 'Viernes', 'Sábado', 'Domingo']
                WHEN lower(strip_accents(validity)) LIKE '%excepto martes%' THEN ['Lunes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
                WHEN lower(strip_accents(validity)) LIKE '%excepto lunes%' THEN ['Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
                -- Todos los días (online o presencial)
                WHEN lower(strip_accents(validity)) LIKE '%todos los dias%' OR lower(strip_accents(validity)) LIKE '%lunes a domingo%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
                -- Rangos comunes
                WHEN lower(strip_accents(validity)) LIKE '%lunes a sabado%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado']
                WHEN lower(strip_accents(validity)) LIKE '%lunes a jueves%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves']
                WHEN lower(strip_accents(validity)) LIKE '%lunes a miercoles%' THEN ['Lunes', 'Martes', 'Miércoles']
                WHEN lower(strip_accents(validity)) LIKE '%miercoles a viernes%' THEN ['Miércoles', 'Jueves', 'Viernes']
                WHEN lower(strip_accents(validity)) LIKE '%miercoles a domingo%' THEN ['Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
                ELSE COALESCE(
                    (
                        SELECT array_agg(d) FROM (
                            SELECT 'Lunes' as d WHERE lower(strip_accents(validity)) LIKE '%lunes%'
                            UNION ALL SELECT 'Martes' WHERE lower(strip_accents(validity)) LIKE '%martes%'
                            UNION ALL SELECT 'Miércoles' WHERE lower(strip_accents(validity)) LIKE '%miercoles%' OR lower(strip_accents(validity)) LIKE '%mie%'
                            UNION ALL SELECT 'Jueves' WHERE lower(strip_accents(validity)) LIKE '%jueves%'
                            UNION ALL SELECT 'Viernes' WHERE lower(strip_accents(validity)) LIKE '%viernes%' OR lower(strip_accents(validity)) LIKE '%vie%'
                            UNION ALL SELECT 'Sábado' WHERE lower(strip_accents(validity)) LIKE '%sabado%' OR lower(strip_accents(validity)) LIKE '%sab%'
                            UNION ALL SELECT 'Domingo' WHERE lower(strip_accents(validity)) LIKE '%domingo%' OR lower(strip_accents(validity)) LIKE '%dom%'
                        )
                    ),
                    ['Todos los días']
                )
            END
        ) as unnested_day
    FROM raw_be
),
exploded_locations AS (
    SELECT 
        bank, title, discount_text, validity, url, image_url, scraped_at, discount_cap, json_expiration_date, unnested_day,
        unnest(
            CASE 
                WHEN location LIKE '%|%' THEN 
                    string_split(regexp_replace(location, '^[^|]+\|\s*', ''), '|')
                ELSE 
                    [location]
            END
        ) as extracted_location
    FROM exploded_be
),
processed_be AS (
    SELECT 
        *,
        TRY_CAST(discount_cap AS INTEGER) as calculated_cap,
        CAST(NULLIF(regexp_extract(discount_text, '(\d+)', 1), '') AS INTEGER) as calculated_discount_pct
    FROM exploded_locations
)
SELECT 
    md5(concat('bancoestado', title, discount_text, extracted_location, unnested_day)) as offer_id,
    md5(upper(trim(regexp_replace(strip_accents(regexp_replace(regexp_replace(regexp_replace(title, '^Disfruta de tu beneficio en ', '', 'i'), '\s*-\s*Descuento.*| - \d+% dcto', '', 'i'), '^Restaurant(e)?\s+|\s+Restaurant(e)?$|^Pasteleria\s+|\s+Pasteleria$|^Heladeria\s+|\s+Heladeria$', '', 'i')), '[^a-zA-Z0-9]', '', 'g')))) as restaurant_id,
    'bancoestado' as bank_id,
    'bancoestado_general' as card_type_id,
    COALESCE(
        CASE 
            WHEN regexp_matches(upper(strip_accents(title)), '(MCDONALD|KFC|JUAN MAESTRO|CHINA WOK|WENDY|DOMINO|DUNKIN|SUSHI BLUES|VOLKA|YOGEN FRUZ|MELT|BURGER KING|DOGGIS|PAPA JOHN|PIZZA HUT|SUBWAY|TARRAGONA|LITTLE CAESAR|LE VICE)') THEN 'all'
            WHEN extracted_location ILIKE '%Metropolitana%' THEN 'stgo'
            WHEN extracted_location ILIKE '%Valparaíso%' OR extracted_location ILIKE '%V Región%' THEN 'valp'
            ELSE (SELECT dl.location_id FROM dim_locations dl WHERE strip_accents(extracted_location) ILIKE '%' || strip_accents(dl.commune) || '%' ORDER BY length(dl.commune) DESC LIMIT 1)
        END,
        'stgo'
    ) as location_id,
    unnested_day as valid_days,
    calculated_discount_pct as discount_pct,
    calculated_cap as discount_cap,
    CASE WHEN calculated_cap IS NOT NULL THEN FALSE ELSE NULL END as discount_cap_is_unlimited,
    NULL as conditions,
    strftime(current_timestamp, '%B') as valid_month,
    COALESCE(
        TRY_CAST(json_expiration_date AS DATE),
        CASE 
            WHEN json_expiration_date IS NOT NULL AND json_expiration_date != '' THEN
                TRY_CAST(
                    regexp_extract(json_expiration_date, '(\d{4})', 1) || '-' ||
                    CASE 
                        WHEN lower(json_expiration_date) ILIKE '%enero%' THEN '01'
                        WHEN lower(json_expiration_date) ILIKE '%febrero%' THEN '02'
                        WHEN lower(json_expiration_date) ILIKE '%marzo%' THEN '03'
                        WHEN lower(json_expiration_date) ILIKE '%abril%' THEN '04'
                        WHEN lower(json_expiration_date) ILIKE '%mayo%' THEN '05'
                        WHEN lower(json_expiration_date) ILIKE '%junio%' THEN '06'
                        WHEN lower(json_expiration_date) ILIKE '%julio%' THEN '07'
                        WHEN lower(json_expiration_date) ILIKE '%agosto%' THEN '08'
                        WHEN lower(json_expiration_date) ILIKE '%septiembre%' THEN '09'
                        WHEN lower(json_expiration_date) ILIKE '%octubre%' THEN '10'
                        WHEN lower(json_expiration_date) ILIKE '%noviembre%' THEN '11'
                        WHEN lower(json_expiration_date) ILIKE '%diciembre%' THEN '12'
                        ELSE '01'
                    END || '-' ||
                    LPAD(regexp_extract(json_expiration_date, '(\d{1,2})\s', 1), 2, '0')
                AS DATE)
            ELSE last_day(CURRENT_DATE)
        END
    ) as expiration_date,
    CASE 
        WHEN url ILIKE '%instagram.com%' OR url ILIKE '%facebook.com%' OR url IS NULL OR url = '' OR url NOT ILIKE '%bancoestado.cl%' 
        THEN 'https://www.bancoestado.cl/content/bancoestado-public/cl/es/home/home/todosuma---bancoestado-personas/un-mes-de-sabores---bancoestado-personas.html#/'
        ELSE url 
    END as source_url,
    image_url,
    trim(extracted_location) as address,
    scraped_at,
    unnested_day = 'Lunes' as d_lunes,
    unnested_day = 'Martes' as d_martes,
    unnested_day IN ('Miércoles', 'Miercoles') as d_miercoles,
    unnested_day = 'Jueves' as d_jueves,
    unnested_day = 'Viernes' as d_viernes,
    unnested_day IN ('Sábado', 'Sabado') as d_sabado,
    unnested_day = 'Domingo' as d_domingo,
    CASE WHEN lower(validity) LIKE '%online%' OR lower(title) LIKE '%online%' THEN TRUE ELSE FALSE END as online
FROM processed_be
WHERE calculated_discount_pct > 0
  AND title NOT ILIKE '%ecook%'
ON CONFLICT (offer_id) DO NOTHING;
