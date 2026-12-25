-- =============================================================================
-- 13. GLOBAL NORMALIZER: valid_days
-- =============================================================================
-- Normalizes the valid_days field to a strict set of values and removes
-- garbage data (like addresses, floors, or full conditions) that slipped through
-- the initial scraper extraction or earlier transformers.

-- Pre-clean split times (e.g. "00: miércoles a domingo" -> "miércoles a domingo")
UPDATE fact_offers
SET valid_days = regexp_replace(valid_days, '^\d+(?:\s*hrs)?\s*:\s*', '', 'i')
WHERE bank_id = 'falabella' AND valid_days LIKE '%:%';

UPDATE fact_offers
SET valid_days = CASE
    -- 1. Exact day string normalization (accents and casing)
    WHEN lower(trim(valid_days, '. ')) IN ('lunes', 'todos los lunes') THEN 'Lunes'
    WHEN lower(trim(valid_days, '. ')) IN ('martes', 'todos los martes') THEN 'Martes'
    WHEN lower(trim(valid_days, '. ')) IN ('miercoles', 'miércoles', 'todos los miercoles', 'todos los miércoles') THEN 'Miércoles'
    WHEN lower(trim(valid_days, '. ')) IN ('jueves', 'todos los jueves') THEN 'Jueves'
    WHEN lower(trim(valid_days, '. ')) IN ('viernes', 'todos los viernes') THEN 'Viernes'
    WHEN lower(trim(valid_days, '. ')) IN ('sabado', 'sábado', 'sabados', 'sábados', 'todos los sabado', 'todos los sábado', 'todos los sabados', 'todos los sábados') THEN 'Sábado'
    WHEN lower(trim(valid_days, '. ')) IN ('domingo', 'domingos', 'todos los domingo', 'todos los domingos') THEN 'Domingo'

    -- 2. "Todos los días" variations
    WHEN (lower(valid_days) LIKE '%todos los d%' OR lower(valid_days) LIKE '%lunes a domingo%') 
         AND lower(valid_days) NOT LIKE '%excepto%' 
         AND lower(valid_days) NOT LIKE '%excluye%' 
         THEN 'Todos los días'
    
    WHEN lower(valid_days) LIKE '%lunes a domingo (excluye mi_rcoles)%' 
         OR lower(valid_days) LIKE '%lunes a domingo (excepto mi_rcoles)%' 
         THEN 'Lunes a Domingo (excluye Miércoles)'

    -- 3. Common ranges (Case Insensitive)
    WHEN lower(valid_days) LIKE '%lunes a jueves y domingo%' THEN 'Lunes a Jueves y Domingo'
    WHEN lower(valid_days) LIKE '%lunes a jueves%' THEN 'Lunes a Jueves'
    WHEN lower(valid_days) LIKE '%lunes a mi_rcoles%' OR lower(valid_days) LIKE '%lunes, martes y mi_rcoles%' THEN 'Lunes a Miércoles'
    WHEN lower(valid_days) LIKE '%lunes a viernes%' THEN 'Lunes a Viernes'
    WHEN lower(valid_days) LIKE '%jueves a domingo%' THEN 'Jueves a Domingo'
    WHEN lower(valid_days) LIKE '%martes a s_bado%' THEN 'Martes a Sábado'
    WHEN lower(valid_days) LIKE '%domingo a mi_rcoles%' THEN 'Domingo a Miércoles'
    WHEN lower(valid_days) LIKE '%domingo a martes%' THEN 'Domingo a Martes'
    WHEN lower(valid_days) LIKE '%mi_rcoles a s_bado%' THEN 'Miércoles a Sábado'
    WHEN lower(valid_days) LIKE '%mi_rcoles a domingo%' THEN 'Miércoles a Domingo'
    WHEN lower(valid_days) LIKE '%viernes a domingo%' THEN 'Viernes a Domingo'

    -- 4. Specific combinations (Pairs and Lists)
    WHEN lower(valid_days) LIKE '%s_bado y domingo%' THEN 'Sábado y Domingo'
    WHEN lower(valid_days) LIKE '%viernes y s_bado%' THEN 'Viernes y Sábado'
    WHEN lower(valid_days) LIKE '%lunes y martes%' THEN 'Lunes y Martes'
    WHEN lower(valid_days) LIKE '%lunes y jueves%' THEN 'Lunes y Jueves'
    WHEN lower(valid_days) LIKE '%lunes y mi_rcoles%' THEN 'Lunes y Miércoles'
    WHEN lower(valid_days) LIKE '%martes y mi_rcoles%' THEN 'Martes y Miércoles'
    WHEN lower(valid_days) LIKE '%mi_rcoles y jueves%' THEN 'Miércoles y Jueves'
    WHEN lower(valid_days) LIKE '%martes, viernes y s_bado%' THEN 'Martes, Viernes y Sábado'
    WHEN lower(valid_days) LIKE '%mi_rcoles, jueves y s_bado%' THEN 'Miércoles, Jueves y Sábado'
    
    -- 5. Dash separated (Vi-Sá-Do)
    WHEN lower(valid_days) LIKE '%vi-s_-%' THEN 'Viernes a Domingo'
    WHEN lower(valid_days) LIKE '%ju-mi-vi%' THEN 'Jueves, Miércoles y Viernes'

    -- 6. Garbage protection (Addresses and complex strings NOT matching days above)
    -- We skip digits if it looks like a time (19:00), but otherwise complex strings with numbers are usually garbage.
    WHEN regexp_matches(lower(valid_days), '\d') AND NOT regexp_matches(lower(valid_days), '\d{2}:\d{2}') THEN 'Consultar'
    WHEN regexp_matches(lower(valid_days), '(av\.|calle|n°|nro|piso|local|mall|plaza|sucursal)') THEN 'Consultar'

    -- 7. Capitalize first letter of anything else that survived the filters
    ELSE upper(substring(valid_days, 1, 1)) || lower(substring(valid_days, 2))
END;

-- =============================================================================
-- 14. SAFETY NET: Recalculate boolean columns from normalized valid_days
-- =============================================================================
-- Structured parser supporting:
--   1. Exclusions (e.g. 'Lunes a Domingo (excluye Miércoles)', 'Todos los días excepto Lunes')
--   2. Forward and wrap-around ranges ('Lunes a Viernes', 'Domingo a Miércoles', 'Todos los días', 'Fin de semana')
--   3. Arbitrary multi-day lists in any order ('Jueves, Miércoles y Viernes', 'Martes y Jueves', GUI combos)
--   4. Preservation rule: if valid_days contains NO recognized day token/pattern
--      (e.g. 'Consultar', 'No especificado', NULL, ''), existing d_* booleans are preserved.

WITH normalized_vd AS (
    SELECT
        offer_id,
        lower(strip_accents(coalesce(valid_days, ''))) AS vd
    FROM fact_offers
),
split_excl AS (
    SELECT
        offer_id,
        vd,
        regexp_matches(vd, '(todos los d|diariamente|toda la semana|fin de semana|lunes|martes|miercoles|jueves|viernes|sabado|domingo)') AS has_day_signal,
        regexp_replace(vd, '(excluye|excepto).*$', '') AS base_part,
        CASE
            WHEN regexp_matches(vd, '(excluye|excepto)')
                THEN regexp_extract(vd, '(?:excluye|excepto)(.*)$', 1)
            ELSE ''
        END AS excl_part
    FROM normalized_vd
),
segments AS (
    SELECT
        offer_id,
        excl_part,
        trim(seg) AS seg
    FROM split_excl,
    UNNEST(regexp_split_to_array(base_part, '(?:\s+y\s+|,\s*|\s*;\s*|[()])')) AS t(seg)
    WHERE has_day_signal
      AND trim(seg) != ''
),
segment_ranges AS (
    SELECT
        offer_id,
        excl_part,
        seg,
        regexp_matches(seg, '(todos los d|diariamente|toda la semana)') AS is_all_days,
        regexp_matches(seg, 'fin de semana') AS is_weekend,
        CASE regexp_extract(seg, '(lunes|martes|miercoles|jueves|viernes|sabado|domingo)\s+a\s+(lunes|martes|miercoles|jueves|viernes|sabado|domingo)', 1)
            WHEN 'lunes' THEN 0 WHEN 'martes' THEN 1 WHEN 'miercoles' THEN 2
            WHEN 'jueves' THEN 3 WHEN 'viernes' THEN 4 WHEN 'sabado' THEN 5
            WHEN 'domingo' THEN 6 ELSE NULL
        END AS range_start,
        CASE regexp_extract(seg, '(lunes|martes|miercoles|jueves|viernes|sabado|domingo)\s+a\s+(lunes|martes|miercoles|jueves|viernes|sabado|domingo)', 2)
            WHEN 'lunes' THEN 0 WHEN 'martes' THEN 1 WHEN 'miercoles' THEN 2
            WHEN 'jueves' THEN 3 WHEN 'viernes' THEN 4 WHEN 'sabado' THEN 5
            WHEN 'domingo' THEN 6 ELSE NULL
        END AS range_end
    FROM segments
),
segment_days AS (
    SELECT
        offer_id,
        excl_part,
        is_all_days
            OR (range_start IS NOT NULL AND ((range_start <= range_end AND 0 BETWEEN range_start AND range_end) OR (range_start > range_end AND (0 >= range_start OR 0 <= range_end))))
            OR (range_start IS NULL AND regexp_matches(seg, '\blunes\b')) AS d_lunes,
        is_all_days
            OR (range_start IS NOT NULL AND ((range_start <= range_end AND 1 BETWEEN range_start AND range_end) OR (range_start > range_end AND (1 >= range_start OR 1 <= range_end))))
            OR (range_start IS NULL AND regexp_matches(seg, '\bmartes\b')) AS d_martes,
        is_all_days
            OR (range_start IS NOT NULL AND ((range_start <= range_end AND 2 BETWEEN range_start AND range_end) OR (range_start > range_end AND (2 >= range_start OR 2 <= range_end))))
            OR (range_start IS NULL AND regexp_matches(seg, '\bmiercoles\b')) AS d_miercoles,
        is_all_days
            OR (range_start IS NOT NULL AND ((range_start <= range_end AND 3 BETWEEN range_start AND range_end) OR (range_start > range_end AND (3 >= range_start OR 3 <= range_end))))
            OR (range_start IS NULL AND regexp_matches(seg, '\bjueves\b')) AS d_jueves,
        is_all_days
            OR (range_start IS NOT NULL AND ((range_start <= range_end AND 4 BETWEEN range_start AND range_end) OR (range_start > range_end AND (4 >= range_start OR 4 <= range_end))))
            OR (range_start IS NULL AND regexp_matches(seg, '\bviernes\b')) AS d_viernes,
        is_all_days OR is_weekend
            OR (range_start IS NOT NULL AND ((range_start <= range_end AND 5 BETWEEN range_start AND range_end) OR (range_start > range_end AND (5 >= range_start OR 5 <= range_end))))
            OR (range_start IS NULL AND regexp_matches(seg, '\bsabados?\b')) AS d_sabado,
        is_all_days OR is_weekend
            OR (range_start IS NOT NULL AND ((range_start <= range_end AND 6 BETWEEN range_start AND range_end) OR (range_start > range_end AND (6 >= range_start OR 6 <= range_end))))
            OR (range_start IS NULL AND regexp_matches(seg, '\bdomingos?\b')) AS d_domingo
    FROM segment_ranges
),
parsed_days AS (
    SELECT
        offer_id,
        bool_or(d_lunes)     AND NOT regexp_matches(max(excl_part), '\blunes\b')     AS d_lunes,
        bool_or(d_martes)    AND NOT regexp_matches(max(excl_part), '\bmartes\b')    AS d_martes,
        bool_or(d_miercoles) AND NOT regexp_matches(max(excl_part), '\bmiercoles\b') AS d_miercoles,
        bool_or(d_jueves)    AND NOT regexp_matches(max(excl_part), '\bjueves\b')    AS d_jueves,
        bool_or(d_viernes)   AND NOT regexp_matches(max(excl_part), '\bviernes\b')   AS d_viernes,
        bool_or(d_sabado)    AND NOT regexp_matches(max(excl_part), '\bsabados?\b')  AS d_sabado,
        bool_or(d_domingo)   AND NOT regexp_matches(max(excl_part), '\bdomingos?\b') AS d_domingo
    FROM segment_days
    GROUP BY offer_id
)
UPDATE fact_offers
SET
    d_lunes     = parsed_days.d_lunes,
    d_martes    = parsed_days.d_martes,
    d_miercoles = parsed_days.d_miercoles,
    d_jueves    = parsed_days.d_jueves,
    d_viernes   = parsed_days.d_viernes,
    d_sabado    = parsed_days.d_sabado,
    d_domingo   = parsed_days.d_domingo
FROM parsed_days
WHERE fact_offers.offer_id = parsed_days.offer_id;
