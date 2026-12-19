DELETE FROM fact_offers WHERE bank_id = 'bancosecurity';

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, expiration_date, conditions, valid_month, source_url, image_url, address, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo, scraped_at)
WITH raw_data AS (
    SELECT 
        json_extract_string(row_to_json(t), '$.title') as title,
        json_extract_string(row_to_json(t), '$.discount_text') as discount_text,
        json_extract_string(row_to_json(t), '$.recurrence') as recurrence,
        json_extract_string(row_to_json(t), '$.location') as location,
        json_extract_string(row_to_json(t), '$.conditions') as conditions,
        json_extract_string(row_to_json(t), '$.description') as description,
        json_extract_string(row_to_json(t), '$.url') as url,
        json_extract_string(row_to_json(t), '$.image_url') as image_url,
        json_extract_string(row_to_json(t), '$.scraped_at') as scraped_at,
        TRY_CAST(json_extract(row_to_json(t), '$.discount_cap') AS INTEGER) as discount_cap_raw,
        json_extract_string(row_to_json(t), '$.expiration_date') as expiration_date_raw
    FROM read_json_auto('{{JSON_BASE_PATH}}/bancosecurity.json') t
    WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
      AND json_extract_string(row_to_json(t), '$.title') != ''
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Rappi%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%PedidosYa%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%- Justo%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%ecook%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%RESTOFANS%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Sacacorchos%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Pesca de los Mekis%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Sabados Domani%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Penguin%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Perry Ellis%'
      AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Trial%'
),
exploded_data AS (
    SELECT 
        r.*,
        unnest(
            CASE 
                -- 1. Try recurrence field first
                WHEN lower(recurrence) ILIKE '%todos los d%as%' OR lower(recurrence) ILIKE '%lunes a domingo%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
                WHEN lower(recurrence) ILIKE '%lunes a viernes%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes']
                WHEN lower(recurrence) ILIKE '%lunes a s%bado%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado']
                WHEN lower(recurrence) ILIKE '%domingo a mi%rcoles%' THEN ['Domingo', 'Lunes', 'Martes', 'Miércoles']
                WHEN lower(recurrence) ILIKE '%lunes a jueves%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves']
                WHEN len(regexp_extract_all(lower(coalesce(recurrence, '')), '(lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bados?|domingos?)')) > 0 
                THEN apply(
                    regexp_extract_all(lower(coalesce(recurrence, '')), '(lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bados?|domingos?)'),
                    x -> CASE 
                        WHEN x = 'lunes' THEN 'Lunes'
                        WHEN x = 'martes' THEN 'Martes'
                        WHEN x IN ('miercoles', 'miércoles') THEN 'Miércoles'
                        WHEN x = 'jueves' THEN 'Jueves'
                        WHEN x = 'viernes' THEN 'Viernes'
                        WHEN x IN ('sabado', 'sábado', 'sabados', 'sábados') THEN 'Sábado'
                        WHEN x IN ('domingo', 'domingos') THEN 'Domingo'
                        ELSE upper(substring(x, 1, 1)) || lower(substring(x, 2))
                    END
                )
                
                -- 2. Fallback to conditions if recurrence is N/A or empty
                WHEN len(regexp_extract_all(lower(coalesce(conditions, '')), '(lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bados?|domingos?)')) > 0 
                THEN apply(
                    regexp_extract_all(lower(coalesce(conditions, '')), '(lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bados?|domingos?)'),
                    x -> CASE 
                        WHEN x = 'lunes' THEN 'Lunes'
                        WHEN x = 'martes' THEN 'Martes'
                        WHEN x IN ('miercoles', 'miércoles') THEN 'Miércoles'
                        WHEN x = 'jueves' THEN 'Jueves'
                        WHEN x = 'viernes' THEN 'Viernes'
                        WHEN x IN ('sabado', 'sábado', 'sabados', 'sábados') THEN 'Sábado'
                        WHEN x IN ('domingo', 'domingos') THEN 'Domingo'
                        ELSE upper(substring(x, 1, 1)) || lower(substring(x, 2))
                    END
                )

                -- 3. Final default
                ELSE ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
            END
        ) as unnested_day
    FROM raw_data r
),
processed_data AS (
    SELECT 
        *,
        -- Card type: Banca Joven vs General
        CASE 
            WHEN title ILIKE '%Banca Joven%' THEN 'bancosecurity_banca_joven'
            WHEN conditions ILIKE '%Banca Joven%' OR conditions ILIKE '%tarjeta de crédito One%' THEN 'bancosecurity_banca_joven'
            ELSE 'bancosecurity_credito'
        END as resolved_card_type,
        -- Discount cap: from scraper field
        discount_cap_raw as calculated_cap,
        -- Discount pct
        CAST(NULLIF(regexp_extract(discount_text, '(\d+)', 1), '') AS INTEGER) as calculated_discount_pct,
        -- Expiration date from scraper
        TRY_CAST(expiration_date_raw AS DATE) as calculated_expiration_date
    FROM exploded_data
)
SELECT 
    md5(concat('bancosecurity', title, discount_text, COALESCE(location, 'all'), unnested_day, resolved_card_type)) as offer_id,
    md5(upper(trim(regexp_replace(strip_accents(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(title, '\s*-\s*Banca Joven\s*$', '', 'i'), '\s*-\s*Justo\s*$', '', 'i'), '^Disfruta de tu beneficio en ', '', 'i'), '\s*-\s*Descuento.*| - \d+% dcto', '', 'i'), '^Restaurant(e)?\s+|\s+Restaurant(e)?$|^Pasteleria\s+|\s+Pasteleria$|^Heladeria\s+|\s+Heladeria$', '', 'i')), '[^a-zA-Z0-9]', '', 'g')))) as restaurant_id,
    'bancosecurity' as bank_id,
    resolved_card_type as card_type_id,
    COALESCE(
        (SELECT dl.location_id FROM dim_locations dl 
         WHERE location ILIKE '%' || dl.commune || '%' 
           AND length(dl.commune) > 3
         ORDER BY length(dl.commune) DESC LIMIT 1),
        (SELECT dl.location_id FROM dim_locations dl 
         WHERE conditions ILIKE '%' || dl.commune || '%' 
           AND length(dl.commune) > 5
         ORDER BY length(dl.commune) DESC LIMIT 1),
        'stgo'
    ) as location_id,
    unnested_day as valid_days,
    calculated_discount_pct as discount_pct,
    calculated_cap as discount_cap,
    CASE
        WHEN calculated_cap IS NOT NULL THEN FALSE
        ELSE NULL
    END as discount_cap_is_unlimited,
    calculated_expiration_date as expiration_date,
    conditions,
    strftime(current_timestamp, '%B') as valid_month,
    url as source_url,
    image_url,
    location as address,
    unnested_day = 'Lunes' as d_lunes,
    unnested_day = 'Martes' as d_martes,
    unnested_day ILIKE '%rcoles' as d_miercoles,
    unnested_day = 'Jueves' as d_jueves,
    unnested_day = 'Viernes' as d_viernes,
    unnested_day ILIKE '%bado%' as d_sabado,
    unnested_day = 'Domingo' as d_domingo,
    scraped_at
FROM processed_data
WHERE calculated_discount_pct > 0
QUALIFY row_number() OVER (PARTITION BY offer_id ORDER BY scraped_at DESC) = 1
ON CONFLICT (offer_id) DO UPDATE SET 
    discount_cap = EXCLUDED.discount_cap,
    discount_cap_is_unlimited = EXCLUDED.discount_cap_is_unlimited,
    expiration_date = COALESCE(EXCLUDED.expiration_date, fact_offers.expiration_date),
    scraped_at = EXCLUDED.scraped_at;
