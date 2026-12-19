DELETE FROM fact_offers WHERE bank_id = 'copec_pay';

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, expiration_date, conditions, valid_month, source_url, image_url, address, online, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo, scraped_at)
WITH raw_data AS (
    SELECT 
        json_extract_string(row_to_json(t), '$.title') as title,
        json_extract_string(row_to_json(t), '$.discount_text') as discount_text,
        json_extract_string(row_to_json(t), '$.recurrence') as recurrence,
        json_extract_string(row_to_json(t), '$.location') as location,
        json_extract_string(row_to_json(t), '$.conditions') as conditions,
        json_extract_string(row_to_json(t), '$.url') as url,
        json_extract_string(row_to_json(t), '$.image_url') as image_url,
        json_extract_string(row_to_json(t), '$.scraped_at') as scraped_at,
        TRY_CAST(json_extract(row_to_json(t), '$.discount_cap') AS INTEGER) as discount_cap_raw,
        json_extract_string(row_to_json(t), '$.expiration_date') as expiration_date_raw,
        CAST(json_extract(row_to_json(t), '$.online') AS BOOLEAN) as is_online
    FROM read_json_auto('{{JSON_BASE_PATH}}/copec_pay.json') t
    WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
),
exploded_data AS (
    SELECT 
        r.*,
        unnest(
            CASE 
                WHEN lower(recurrence) ILIKE '%todos los d%as%' OR lower(recurrence) ILIKE '%lunes a domingo%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
                WHEN lower(recurrence) ILIKE '%lunes a viernes%' THEN ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes']
                WHEN len(regexp_extract_all(lower(coalesce(recurrence, '')), '(lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bado|domingo)')) > 0 
                THEN apply(
                    regexp_extract_all(lower(coalesce(recurrence, '')), '(lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bado|domingo)'),
                    x -> CASE 
                        WHEN x = 'lunes' THEN 'Lunes'
                        WHEN x = 'martes' THEN 'Martes'
                        WHEN x IN ('miercoles', 'miércoles') THEN 'Miércoles'
                        WHEN x = 'jueves' THEN 'Jueves'
                        WHEN x = 'viernes' THEN 'Viernes'
                        WHEN x IN ('sabado', 'sábado') THEN 'Sábado'
                        WHEN x = 'domingo' THEN 'Domingo'
                        ELSE x
                    END
                )
                ELSE ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
            END
        ) as unnested_day
    FROM raw_data r
)
SELECT 
    md5(concat('copec_pay', title, discount_text, unnested_day)) as offer_id,
    md5(upper(trim(regexp_replace(strip_accents(regexp_replace(regexp_replace(regexp_replace(title, '^Disfruta de tu beneficio en ', '', 'i'), '\s*-\s*Descuento.*| - \d+% dcto', '', 'i'), '^Restaurant(e)?\s+|\s+Restaurant(e)?$|^Pasteleria\s+|\s+Pasteleria$|^Heladeria\s+|\s+Heladeria$', '', 'i')), '[^a-zA-Z0-9]', '', 'g')))) as restaurant_id,
    'copec_pay' as bank_id,
    'copec_pay_general' as card_type_id,
    'all' as location_id,
    unnested_day as valid_days,
    CAST(NULLIF(regexp_extract(discount_text, '(\d+)', 1), '') AS INTEGER) as discount_pct,
    discount_cap_raw as discount_cap,
    CASE
        WHEN discount_cap_raw IS NOT NULL THEN FALSE
        ELSE NULL
    END as discount_cap_is_unlimited,
    TRY_CAST(expiration_date_raw AS DATE) as expiration_date,
    conditions,
    strftime(current_timestamp, '%B') as valid_month,
    url as source_url,
    image_url,
    location as address,
    COALESCE(is_online, FALSE) as online,
    unnested_day = 'Lunes' as d_lunes,
    unnested_day = 'Martes' as d_martes,
    unnested_day ILIKE '%rcoles' as d_miercoles,
    unnested_day = 'Jueves' as d_jueves,
    unnested_day = 'Viernes' as d_viernes,
    unnested_day ILIKE '%bado%' as d_sabado,
    unnested_day = 'Domingo' as d_domingo,
    scraped_at
FROM exploded_data
WHERE CAST(NULLIF(regexp_extract(discount_text, '(\d+)', 1), '') AS INTEGER) > 0
QUALIFY row_number() OVER (PARTITION BY offer_id ORDER BY scraped_at DESC) = 1
ON CONFLICT (offer_id) DO UPDATE SET 
    discount_cap = EXCLUDED.discount_cap,
    expiration_date = COALESCE(EXCLUDED.expiration_date, fact_offers.expiration_date),
    online = EXCLUDED.online,
    scraped_at = EXCLUDED.scraped_at;
