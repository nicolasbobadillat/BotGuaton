-- =============================================================================
-- SCRAPER PATCHES: Datos que están en las webs pero los scrapers no extraen bien
-- Los scrapers visitan las páginas pero fallan al extraer location_details,
-- días específicos por sucursal, o datos de páginas de detalle.
-- Este archivo compensa esas limitaciones hasta que se arreglen los scrapers.
-- Se ejecuta DESPUÉS de todos los transformers de banco.
-- =============================================================================

-- 0. Limpiar inserciones manuales anteriores (evita datos stale)
DELETE FROM fact_offers WHERE conditions = 'Manual Insert';

-- 1. Asegurar que existen las ubicaciones necesarias
INSERT INTO dim_locations (location_id, commune, region) VALUES
    ('mpno', 'Mall Plaza Norte', 'Metropolitana'),
    ('mpto', 'Mall Plaza Tobalaba', 'Metropolitana'),
    ('mmai', 'Mall Plaza Maipu', 'Metropolitana'),
    ('isid', 'Isidora 3000', 'Metropolitana'),
    ('vimp', 'Vivo Imperio', 'Metropolitana'),
    ('pdeh', 'Portal La Dehesa', 'Metropolitana'),
    ('pbel', 'Patio Bellavista', 'Metropolitana'),
    ('coch', 'Cochoa', 'Valparaíso'),
    ('cvvi', 'Curacaví', 'Metropolitana'),
    ('pirq', 'Pirque', 'Metropolitana'),
    ('pual', 'Puente Alto', 'Metropolitana'),
    ('llan', 'Llanquihue', 'Los Lagos')
ON CONFLICT DO NOTHING;

-- 2. Asegurar que existen los tipos de tarjeta
INSERT INTO dim_card_types (card_type_id, bank_id, card_name, tier)
VALUES ('falabella_cmr', 'falabella', 'CMR', 1)
ON CONFLICT DO NOTHING;

-- 3. Asegurar que los restaurantes existen en dim_restaurants
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category) VALUES
    (md5('TIGREBRAVO'), 'Tigre Bravo', 'TIGREBRAVO', 'Restaurante'),
    (md5('VAPIANO'), 'Vapiano', 'VAPIANO', 'Restaurante'),
    (md5('LAPIAZZA'), 'La Piazza', 'LAPIAZZA', 'Restaurante'),
    (md5('LAPIAZZZZZA'), 'La Piazzzzza', 'LAPIAZZZZZA', 'Restaurante'),
    (md5('MAMMAGAUCHA'), 'Mamma Gaucha', 'MAMMAGAUCHA', 'Restaurante'),
    (md5('PISTACHO'), 'Pistacho', 'PISTACHO', 'Restaurante'),
    (md5('LACAPERUCITAYELLOBO'), 'La Caperucita y el Lobo', 'LACAPERUCITAYELLOBO', 'Restaurante'),
    (md5('CAOBABAR'), 'Caoba Bar', 'CAOBABAR', 'Restaurante'),
    (md5('SILOS'), 'Silos', 'SILOS', 'Restaurante'),
    (md5('DOMINGABISTRO'), 'Dominga Bistro', 'DOMINGABISTRO', 'Restaurante'),
    (md5('LASANTORIA'), 'La Santoria', 'LASANTORIA', 'Restaurante'),
    (md5('MONACOSPORTBAR'), 'Monaco Sport Bar', 'MONACOSPORTBAR', 'Restaurante'),
    (md5('MUUGRILL'), 'Muu grill', 'MUUGRILL', 'Restaurante'),
    (md5('THETEARAPYHOUSE'), 'The Tearapy House', 'THETEARAPYHOUSE', 'Restaurante'),
    (md5('CASTANO'), 'Castaño', 'CASTANO', 'Antojo'),
    (md5('CAFEFIKA'), 'Café FIKA', 'CAFEFIKA', 'Antojo')
ON CONFLICT DO NOTHING;

-- 3b. Insertar Antojos manuales Ripley (Castaño y Café FIKA)
INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, conditions, valid_month, scraped_at,
    d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo, source_url)
VALUES
    -- Castaño 30% todos los días
    (md5('ripley_castano_30_lunes'),    md5('CASTANO'), 'ripley', 'ripley_credito', 'all', 'Lunes',     30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, true,  false, false, false, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_castano_30_martes'),   md5('CASTANO'), 'ripley', 'ripley_credito', 'all', 'Martes',    30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, true,  false, false, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_castano_30_miercoles'),md5('CASTANO'), 'ripley', 'ripley_credito', 'all', 'Miércoles', 30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, true,  false, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_castano_30_jueves'),   md5('CASTANO'), 'ripley', 'ripley_credito', 'all', 'Jueves',    30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, true,  false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_castano_30_viernes'),  md5('CASTANO'), 'ripley', 'ripley_credito', 'all', 'Viernes',   30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, true,  false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_castano_30_sabado'),   md5('CASTANO'), 'ripley', 'ripley_credito', 'all', 'Sábado',    30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, false, true,  false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_castano_30_domingo'),  md5('CASTANO'), 'ripley', 'ripley_credito', 'all', 'Domingo',   30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, false, false, true, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    -- Café FIKA 20% todos los días
    (md5('ripley_fika_20_lunes'),    md5('CAFEFIKA'), 'ripley', 'ripley_credito', 'all', 'Lunes',     20, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, true,  false, false, false, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_fika_20_martes'),   md5('CAFEFIKA'), 'ripley', 'ripley_credito', 'all', 'Martes',    20, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, true,  false, false, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_fika_20_miercoles'),md5('CAFEFIKA'), 'ripley', 'ripley_credito', 'all', 'Miércoles', 20, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, true,  false, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_fika_20_jueves'),   md5('CAFEFIKA'), 'ripley', 'ripley_credito', 'all', 'Jueves',    20, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, true,  false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_fika_20_viernes'),  md5('CAFEFIKA'), 'ripley', 'ripley_credito', 'all', 'Viernes',   20, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, true,  false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_fika_20_sabado'),   md5('CAFEFIKA'), 'ripley', 'ripley_credito', 'all', 'Sábado',    20, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, false, true,  false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_fika_20_domingo'),  md5('CAFEFIKA'), 'ripley', 'ripley_credito', 'all', 'Domingo',   20, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, false, false, true, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    
    (md5('ripley_barrio_chicken_30_miercoles'), md5('BARRIOCHICKEN'), 'ripley', 'ripley_credito', 'all', 'Miércoles', 30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, true, false, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_marley_coffee_30_miercoles'), md5('MARLEYCOFFEE'), 'ripley', 'ripley_credito', 'all', 'Miércoles', 30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, true, false, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    
    (md5('ripley_papajohns_40_jueves'), md5('PAPAJOHNS'), 'ripley', 'ripley_credito', 'all', 'Jueves', 40, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, true, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_mamut_30_jueves'), md5('MAMUT'), 'ripley', 'ripley_credito', 'all', 'Jueves', 30, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, true, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones'),
    (md5('ripley_coppelia_40_jueves'), md5('COPPELIA'), 'ripley', 'ripley_credito', 'all', 'Jueves', 40, DATE '2026-04-30', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, true, false, false, false, 'https://www.bancoripley.cl/beneficios-y-promociones')
ON CONFLICT (offer_id) DO NOTHING;

-- Falabella manual inserts for Mamma Gaucha and La Piazzzzza (Expirados al 2026-07-31)
-- INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, conditions, valid_month, scraped_at,
--     d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo, source_url)
-- VALUES
--     (md5('falabella_mamma_gaucha_40_viernes'), md5('MAMMAGAUCHA'), 'falabella', 'falabella_cmr', 'all', 'Viernes', 40, DATE '2026-07-31', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, true, false, false, 'https://www.bancofalabella.cl/descuentos/detalle/mamma-gaucha-coyhaique'),
--     (md5('falabella_la_piazzzzza_40_todos'), md5('LAPIAZZZZZA'), 'falabella', 'falabella_cmr', 'all', 'Todos los días', 40, DATE '2026-07-31', 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, true, true, true, true, true, true, true, 'https://www.bancofalabella.cl/descuentos')
-- ON CONFLICT (offer_id) DO NOTHING;

-- 4. Insertar ofertas del usuario
--    Estas ofertas complementan lo que el scraper captura (días/ubicaciones extra)
-- INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, address, conditions, valid_month, scraped_at)
--    -- End of manual offers
--
-- ON CONFLICT (offer_id) DO UPDATE SET
--     valid_days = excluded.valid_days,
--     address = excluded.address,
--     bank_id = excluded.bank_id,
--     card_type_id = excluded.card_type_id,
--     location_id = excluded.location_id,
--     discount_pct = excluded.discount_pct;

-- 5. Set custom category overrides

-- 6. Instagram handles (poblado manualmente, automatizable después)
UPDATE dim_restaurants SET instagram = '@domingabistro' WHERE normalized_name = 'DOMINGA BISTRO';
UPDATE dim_restaurants SET instagram = '@tigrebravocl' WHERE normalized_name = 'TIGRE BRAVO';
UPDATE dim_restaurants SET instagram = '@vapianocl' WHERE normalized_name = 'VAPIANO';
UPDATE dim_restaurants SET instagram = '@muugrillcl' WHERE normalized_name = 'MUU GRILL';
UPDATE dim_restaurants SET instagram = '@caobabarcl' WHERE normalized_name = 'CAOBA BAR';
UPDATE dim_restaurants SET instagram = '@pistachocl' WHERE normalized_name = 'PISTACHO';
