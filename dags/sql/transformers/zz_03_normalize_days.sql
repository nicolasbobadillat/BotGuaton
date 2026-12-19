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
-- This runs AFTER text normalization, so any encoding corruption, plurals,
-- or unexpected variants are already cleaned up. The booleans are now
-- guaranteed to match the canonical valid_days text.
-- This covers: single days, ranges ("Lunes a Viernes"), combos ("Sábado y Domingo"),
-- and "Todos los días".

UPDATE fact_offers
SET 
    d_lunes = CASE 
        WHEN valid_days = 'Lunes' THEN TRUE
        WHEN valid_days IN ('Todos los días', 'Lunes a Viernes', 'Lunes a Jueves', 'Lunes a Miércoles', 'Lunes a Jueves y Domingo', 'Lunes y Martes', 'Lunes y Jueves', 'Lunes y Miércoles') THEN TRUE
        WHEN valid_days IN ('Domingo a Miércoles', 'Domingo a Martes') THEN TRUE
        ELSE FALSE
    END,
    d_martes = CASE 
        WHEN valid_days = 'Martes' THEN TRUE
        WHEN valid_days IN ('Todos los días', 'Lunes a Viernes', 'Lunes a Jueves', 'Lunes a Miércoles', 'Lunes a Jueves y Domingo', 'Lunes y Martes', 'Martes y Miércoles', 'Martes a Sábado', 'Martes, Viernes y Sábado') THEN TRUE
        WHEN valid_days IN ('Domingo a Miércoles', 'Domingo a Martes') THEN TRUE
        ELSE FALSE
    END,
    d_miercoles = CASE 
        WHEN valid_days = 'Miércoles' THEN TRUE
        WHEN valid_days IN ('Todos los días', 'Lunes a Viernes', 'Lunes a Jueves', 'Lunes a Miércoles', 'Lunes a Jueves y Domingo', 'Martes y Miércoles', 'Martes a Sábado', 'Miércoles a Sábado', 'Miércoles, Jueves y Sábado', 'Lunes y Miércoles', 'Miércoles a Domingo', 'Miércoles y Jueves') THEN TRUE
        WHEN valid_days = 'Domingo a Miércoles' THEN TRUE
        WHEN valid_days = 'Lunes a Domingo (excluye Miércoles)' THEN FALSE
        ELSE FALSE
    END,
    d_jueves = CASE 
        WHEN valid_days = 'Jueves' THEN TRUE
        WHEN valid_days IN ('Todos los días', 'Lunes a Viernes', 'Lunes a Jueves', 'Lunes a Jueves y Domingo', 'Martes a Sábado', 'Miércoles a Sábado', 'Miércoles, Jueves y Sábado', 'Lunes y Jueves', 'Jueves, Miércoles y Viernes', 'Jueves a Domingo', 'Miércoles a Domingo', 'Miércoles y Jueves') THEN TRUE
        ELSE FALSE
    END,
    d_viernes = CASE 
        WHEN valid_days = 'Viernes' THEN TRUE
        WHEN valid_days IN ('Todos los días', 'Lunes a Viernes', 'Martes a Sábado', 'Miércoles a Sábado', 'Viernes a Domingo', 'Viernes y Sábado', 'Martes, Viernes y Sábado', 'Jueves, Miércoles y Viernes', 'Jueves a Domingo', 'Miércoles a Domingo') THEN TRUE
        ELSE FALSE
    END,
    d_sabado = CASE 
        WHEN valid_days = 'Sábado' THEN TRUE
        WHEN valid_days IN ('Todos los días', 'Martes a Sábado', 'Miércoles a Sábado', 'Viernes a Domingo', 'Sábado y Domingo', 'Viernes y Sábado', 'Martes, Viernes y Sábado', 'Miércoles, Jueves y Sábado', 'Jueves a Domingo', 'Miércoles a Domingo') THEN TRUE
        ELSE FALSE
    END,
    d_domingo = CASE 
        WHEN valid_days = 'Domingo' THEN TRUE
        WHEN valid_days IN ('Todos los días', 'Viernes a Domingo', 'Sábado y Domingo', 'Lunes a Jueves y Domingo', 'Domingo a Miércoles', 'Domingo a Martes', 'Jueves a Domingo', 'Miércoles a Domingo') THEN TRUE
        ELSE FALSE
    END;
