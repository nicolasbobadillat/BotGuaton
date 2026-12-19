-- =============================================================================
-- OVERRIDES: Correcciones a datos del scraper
-- Arregla locations, card types, días, y limpia ofertas expiradas/duplicadas.
-- Se ejecuta DESPUÉS de zz_01 (scraper patches).
-- =============================================================================
--
-- REFERENCIA: Tipos de Cocina válidos para cuisine_type (dim_restaurants)
-- ─────────────────────────────────────────────────────────────────────────
--   Burger / Hamburguesa  🍔    |  Pizza           🍕
--   Sandwich / Sanguche   🥪    |  Completos       🌭
--   Sushi / Japonesa      🍣    |  Pollo / Chicken 🍗
--   Cafe / Cafeteria      ☕    |  Pasteleria      🍰
--   Panaderia             🍞    |  Chocolate       🍫
--   Heladeria / Helado    🍨    |  Jugo / Bebidas  🥤
--   Asiatica / China / Wok🥡    |  Mexicana        🌮
--   Grill / Carnes        🥩    |  General         🍽️
--   Galleta               🍪    |  Donas           🍩
--   Pretzel               🥨    |  Postres         🍰
-- ─────────────────────────────────────────────────────────────────────────

-- Overrides de Tipo de Cocina (cuisine_type) y Categoría para McDonalds y Domino's
UPDATE dim_restaurants 
SET category = 'Antojo', cuisine_type = 'Burger' 
WHERE name ILIKE '%mcdonald%';

UPDATE dim_restaurants 
SET category = 'Antojo', cuisine_type = 'Pizza' 
WHERE name ILIKE '%domino%';



-- =============================================================================
-- BICE
-- =============================================================================


-- =============================================================================
-- TEMPORARY MONTHLY OVERRIDES (Self-Cleaning)
-- =============================================================================

-- Eliminar ofertas con nombres inválidos extraídos erróneamente por scrapers (BICE / Cencosud)
DELETE FROM fact_offers 
WHERE restaurant_id IN (
    SELECT restaurant_id FROM dim_restaurants 
    WHERE name ILIKE '%Válido desde el%' 
       OR name ILIKE '%Valido desde el%'
       OR name ILIKE '%Platos preparados todos los días%'
       OR name ILIKE '%Descuentos en comida todos los días%'
)
AND CURRENT_DATE <= DATE '2026-11-30';

-- Santander: Barrica 94 solo Viernes (User request - Santander tiene typo 'viermes' en web - Expiración: 2026-11-30)
UPDATE fact_offers 
SET valid_days = 'Viernes',
    d_lunes = FALSE,
    d_martes = FALSE,
    d_miercoles = FALSE,
    d_jueves = FALSE,
    d_viernes = TRUE,
    d_sabado = FALSE,
    d_domingo = FALSE
WHERE bank_id = 'santander' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE strip_accents(name) ILIKE '%barrica 94%')
  AND CURRENT_DATE <= DATE '2026-11-30';

-- Dominga Bistró: solo Domingos (User request - scrapers default a Lunes - Expiración: 2026-11-30)
UPDATE fact_offers 
SET valid_days = 'Domingo',
    d_lunes = FALSE,
    d_martes = FALSE,
    d_miercoles = FALSE,
    d_jueves = FALSE,
    d_viernes = FALSE,
    d_sabado = FALSE,
    d_domingo = TRUE
WHERE restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE strip_accents(name) ILIKE '%dominga bistr%')
  AND (valid_days ILIKE '%lunes%' OR d_lunes = TRUE)
  AND CURRENT_DATE <= DATE '2026-11-30';


-- Banco Estado: Londres 45 solo Miércoles y Jueves (User request - Expirado al 2026-07-31)
-- UPDATE fact_offers 
-- SET valid_days = 'Miércoles y Jueves',
--     d_lunes = FALSE,
--     d_martes = FALSE,
--     d_miercoles = TRUE,
--     d_jueves = TRUE,
--     d_viernes = FALSE,
--     d_sabado = FALSE,
--     d_domingo = FALSE
-- WHERE bank_id = 'bancoestado' 
--   AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Londres 45%')
--   AND CURRENT_DATE <= DATE '2026-07-31';

-- Banco de Chile: Riccione solo Jueves (User request)
UPDATE fact_offers 
SET valid_days = 'Jueves',
    d_lunes = FALSE,
    d_martes = FALSE,
    d_miercoles = FALSE,
    d_jueves = TRUE,
    d_viernes = FALSE,
    d_sabado = FALSE,
    d_domingo = FALSE
WHERE bank_id = 'bancochile' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Riccione%')
  AND CURRENT_DATE <= DATE '2026-07-31';


-- Security: Extender expiracion Las Tranqueras hasta fin de abril (User request)
UPDATE fact_offers 
SET expiration_date = '2026-04-30'
WHERE bank_id = 'bancosecurity' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Las Tranqueras%')
  AND CURRENT_DATE <= DATE '2026-04-30';

-- Falabella: Taberna Nose Puerto Varas venció el 31 de agosto de 2026 (User request)
UPDATE fact_offers 
SET expiration_date = DATE '2026-08-31'
WHERE bank_id = 'falabella' 
  AND (source_url ILIKE '%taberna-nose%' OR restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Taberna Nose%'))
  AND CURRENT_DATE <= DATE '2026-09-30';

-- Scotiabank: Excluir Visa Days y Especial Scotia Marketplace (User request)
DELETE FROM fact_offers 
WHERE bank_id = 'scotiabank' 
  AND (restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Visa Days%' OR name ILIKE '%Especial Scotia%')
       OR source_url ILIKE '%VISADAYS%' 
       OR source_url ILIKE '%scotiamarketplace%')
  AND CURRENT_DATE <= DATE '2026-09-30';

-- Bice: Ocultar Las Rocas y Vinopolis hasta fin de mes (User request)
DELETE FROM fact_offers
WHERE bank_id = 'bice'
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Las Rocas%' OR name ILIKE '%Vinopolis%')
  AND CURRENT_DATE <= DATE '2026-04-30';

-- Santander: Ciros (Expires explicitly on 2026-03-31, but only applies during March 2026)
-- If the current date is in April 2026 or later, this override naturally stops executing.
UPDATE fact_offers 
SET expiration_date = '2026-03-31'
WHERE bank_id = 'santander' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Ciros%')
  AND CURRENT_DATE <= DATE '2026-03-31';

-- Internacional: Bar Santiago (Expires explicitly on 2026-03-31, but only applies during March 2026)
UPDATE fact_offers 
SET expiration_date = '2026-03-31'
WHERE bank_id = 'internacional' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Bar Santiago%')
  AND CURRENT_DATE <= DATE '2026-03-31';

-- Santander: Curacaribs hasta fin de junio (User request)
UPDATE fact_offers 
SET expiration_date = '2026-06-30'
WHERE bank_id = 'santander' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%CuracaRibs%')
  AND CURRENT_DATE <= DATE '2026-06-30';

-- Domingo's (Bice / Security): Solo válido los Jueves. La palabra "Domingo" en el nombre del restaurante generó erróneamente d_domingo = TRUE durante el scraping (Expiración: 2026-08-31).
UPDATE fact_offers 
SET valid_days = 'Jueves',
    d_lunes = FALSE,
    d_martes = FALSE,
    d_miercoles = FALSE,
    d_jueves = TRUE,
    d_viernes = FALSE,
    d_sabado = FALSE,
    d_domingo = FALSE
WHERE restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Domingo%')
  AND CURRENT_DATE <= DATE '2026-08-31';

DELETE FROM fact_offers
WHERE restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Domingo%')
  AND valid_days = 'Domingo'
  AND CURRENT_DATE <= DATE '2026-08-31';

-- BancoEstado: En Domingo solo aplica 'La Independiente'. Las demás ofertas genéricas 'Todos los días' de BancoEstado se desactivan para Domingo (Expiración: 2026-08-31).
UPDATE fact_offers
SET d_domingo = FALSE
WHERE bank_id = 'bancoestado'
  AND restaurant_id NOT IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%La Independiente%')
  AND CURRENT_DATE <= DATE '2026-08-31';


-- Eliminar entradas genéricas 'Consultar'
DELETE FROM fact_offers
WHERE bank_id = 'bice' AND valid_days = 'Consultar'
AND restaurant_id IN (
    SELECT restaurant_id FROM dim_restaurants
    WHERE name ILIKE '%Aurea%' OR name ILIKE '%Pescados Capitales%' OR name ILIKE '%Maadaam%'
);

-- Carnivo -> Temuco
UPDATE fact_offers SET location_id = 'temu'
WHERE bank_id = 'bci' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Carnivo%');

-- Don Carlos -> Las Condes
UPDATE fact_offers SET location_id = 'lcon'
WHERE bank_id = 'bci' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Don Carlos%');

-- Casa Vitalis -> Vitacura (JSON has "Ver sitio" as location, falls to stgo)
UPDATE fact_offers SET location_id = 'vita'
WHERE bank_id = 'bci' AND location_id = 'stgo'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Vitalis%');

-- =============================================================================
-- CENCOSUD
-- =============================================================================

-- La Pergola Restobar -> Peñalolén (JSON says "Peñalolen" without accent, no match)
UPDATE fact_offers SET location_id = 'pena'
WHERE bank_id = 'cencosud' AND location_id = 'stgo'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Pergola%');

-- =============================================================================
-- FALABELLA
-- =============================================================================

-- Sushi & Burger Home -> Viña del Mar + Reñaca (JSON has "Región de Valparaíso", falls to stgo)
-- Step 1: Update existing row to Viña del Mar
UPDATE fact_offers SET location_id = 'vina'
WHERE bank_id = 'falabella' AND location_id = 'stgo'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Sushi%Burger Home%');

-- Step 2: Insert duplicate for Reñaca
INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, conditions, valid_month, source_url, image_url, address, expiration_date, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
SELECT md5(offer_id || '_rena'), restaurant_id, bank_id, card_type_id,
       'rena', valid_days, discount_pct, discount_cap,
       discount_cap_is_unlimited, conditions, valid_month, source_url,
       image_url, address, expiration_date, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
FROM fact_offers
WHERE bank_id = 'falabella' AND location_id = 'vina'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Sushi%Burger Home%')
ON CONFLICT (offer_id) DO NOTHING;

-- Sushi Blues: eliminar Martes con Falabella por estética en lámina
DELETE FROM fact_offers
WHERE bank_id = 'falabella' 
  AND valid_days = 'Martes'
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Sushi Blues%');

-- =============================================================================
-- BANCO DE CHILE — All location matching now handled by transformer
-- (commune extracted from after last dash in location field)
-- =============================================================================

-- Dominga Bistro: ya no tiene descuento en marzo (Expirado - Limpiado según Regla 8)
-- DELETE FROM fact_offers WHERE bank_id = 'bancochile' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Dominga Bistro%');

-- =============================================================================
-- SCOTIABANK
-- =============================================================================

-- Prístino: Override antiguo de 'solo Martes' removido porque en septiembre Scotiabank tiene 50% los viernes
-- DELETE FROM fact_offers WHERE bank_id = 'scotiabank' AND valid_days != 'Martes' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Prístino%');

-- Pasta Basta -> 50% (Scotiabank API says 30% in title but 50% in conditions)
UPDATE fact_offers SET discount_pct = 50
WHERE bank_id = 'scotiabank' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Pasta Basta%');


-- =============================================================================
-- ITAÚ
-- =============================================================================
-- La Pastelería del Cerro (Itaú): no es cadena puede confundir
UPDATE dim_restaurants SET is_chain = FALSE WHERE name ILIKE '%Pastelería del Cerro%' OR name ILIKE '%Pasteleria del Cerro%';

-- Los Volcanes -> Puerto Varas
UPDATE fact_offers SET location_id = 'pvar'
WHERE bank_id = 'itau' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Los Volcanes%');

-- The Ñaños -> Temuco
UPDATE fact_offers SET location_id = 'temu'
WHERE bank_id = 'itau' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%The Ñaños%');

-- Ágape -> Viña del Mar
UPDATE fact_offers SET location_id = 'vina'
WHERE bank_id = 'itau' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Ágape%');

-- =============================================================================
-- CENCOSUD
-- =============================================================================
-- Mirador del Alto -> location mira
UPDATE fact_offers SET location_id = 'mira'
WHERE bank_id = 'cencosud' AND address ILIKE '%Mirador del Alto%';

-- =============================================================================
-- SANTANDER
-- =============================================================================
-- Infiltrados: solo Viernes y Sábado (User request: scraper detectó erróneamente 'Todos los días' por la frase 'todos los días viernes y sábados')
UPDATE fact_offers 
SET valid_days = 'Viernes y Sábado',
    d_lunes = FALSE,
    d_martes = FALSE,
    d_miercoles = FALSE,
    d_jueves = FALSE,
    d_viernes = TRUE,
    d_sabado = TRUE,
    d_domingo = FALSE
WHERE bank_id = 'santander' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Infiltrados%')
  AND CURRENT_DATE <= DATE '2026-09-30';

-- Cuk, Mundo del Vino, Curacaribs -> Online
UPDATE dim_restaurants SET category = 'Online' WHERE name ILIKE '%Cuk%';
UPDATE dim_restaurants SET category = 'Online' WHERE name ILIKE '%Mundo del Vino%';
UPDATE dim_restaurants SET category = 'Online' WHERE name ILIKE '%Curacaribs%';

-- Capri, Sushi Nikkei -> Crédito/Débito
UPDATE fact_offers SET card_type_id = 'santander_credito_debito'
WHERE bank_id = 'santander' AND card_type_id = 'santander_general'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Capri%' OR name ILIKE '%Sushi Nikkei%');

-- Sushi Nikkei -> Eliminar Santiago genérico
DELETE FROM fact_offers
WHERE bank_id = 'santander' AND location_id = 'stgo'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Sushi Nikkei%');

-- Barrio Chicken: Rename + Antojo
UPDATE dim_restaurants SET name = 'Barrio Chicken', category = 'Antojo' WHERE name = 'Barrio Chick''en';

-- =============================================================================
-- RIPLEY
-- =============================================================================
-- Demencia -> Eliminar Lunes
DELETE FROM fact_offers
WHERE bank_id = 'ripley' AND valid_days = 'LUNES'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Demencia%');

-- Jardín Mallinkrodt -> Eliminar Martes
DELETE FROM fact_offers
WHERE bank_id = 'ripley' AND valid_days = 'MARTES'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Jardín Mallinkrodt%');

-- La Sociedad -> Restaurante
UPDATE dim_restaurants SET category = 'Restaurante' WHERE name ILIKE '%La Sociedad%';

-- Burger King Wallet -> Eliminar (User request)
DELETE FROM fact_offers 
WHERE bank_id = 'ripley' 
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Burger King Wallet%');

-- =============================================================================
-- FALABELLA: Correcciones de Location
-- =============================================================================

-- Jeró Bistro -> Puchuncaví
UPDATE fact_offers SET location_id = 'puch'
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Jeró Bistro%');

-- Vendetta: Bellavista -> Patio Bellavista
UPDATE fact_offers SET location_id = 'pbel'
WHERE location_id = 'bell' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Vendetta%');

-- Mamut -> Todos los locales
UPDATE fact_offers SET location_id = 'all', address = 'Todos los locales'
WHERE restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Mamut%');


-- Sakura (Falabella) -> Santiago / R. Metropolitana (Generic override)
UPDATE fact_offers SET location_id = 'stgo'
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Sakura%');

-- =============================================================================
-- FALABELLA: Correcciones de Card Type
-- =============================================================================
-- Frida Kahlo, El Bodegón, Mamut: Elite -> CMR
UPDATE fact_offers SET card_type_id = 'falabella_cmr'
WHERE bank_id = 'falabella' AND card_type_id = 'falabella_elite'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Frida Kahlo%' OR name ILIKE '%El Bodegon%' OR name ILIKE '%Mamut%');

-- Frida Kahlo (Falabella): User requested valid days to explicitly be Lunes a Jueves
UPDATE fact_offers SET valid_days = 'Lunes a Jueves'
WHERE bank_id = 'falabella' 
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Frida Kahlo%')
AND CURRENT_DATE <= DATE '2026-07-31';

-- Muu Grill (Falabella) -> Isidora 3000 (User request: change from Las Condes)
UPDATE fact_offers SET location_id = 'isid', address = 'Isidora Goyenechea 3000, Las Condes'
WHERE bank_id = 'falabella' AND (location_id = 'lcon' OR location_id = 'alto')
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Muu Grill%');

-- Rocoto (Falabella) -> Ñuñoa (User request: change from Valdivia, likely mis-matched from Pedro de Valdivia street)
UPDATE fact_offers SET location_id = 'nuno', address = 'Pedro de Valdivia 2573, Ñuñoa'
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Rocoto%')
AND location_id = 'vald';

-- Mahuida Pizza (Falabella) -> Talca (User request)
UPDATE fact_offers SET location_id = 'talm', address = 'Talca'
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Mahuida Pizza%');

-- Augusta Bar (Falabella) -> Concepción (User request)
UPDATE fact_offers SET location_id = 'conp', address = 'Concepción'
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Augusta Bar%');

-- Bianco latte -> Antojo (Deshabilitado: Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo' WHERE name ILIKE '%Bianco latte%';

-- =============================================================================
-- FALABELLA: Eliminar días incorrectos
-- =============================================================================
-- Tigre Bravo: Eliminar Santiago genérico
DELETE FROM fact_offers
WHERE bank_id = 'falabella' AND location_id = 'stgo'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Tigre Bravo%');

-- Marola -> Pupuya
UPDATE fact_offers SET location_id = 'pupu', address = 'Playa de Pupuya'
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Marola%');

-- Vapiano -> Expandir a Las Condes y Providencia
CREATE OR REPLACE TEMP TABLE _vapiano_ref AS
SELECT restaurant_id, bank_id, card_type_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, expiration_date, conditions, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
FROM fact_offers
WHERE bank_id = 'falabella'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Vapiano%');

DELETE FROM fact_offers
WHERE bank_id = 'falabella'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Vapiano%');

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, expiration_date, conditions, address, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
SELECT
    md5(concat('falabella_vapiano_', v.addr, '_', r.valid_days, '_', r.card_type_id)),
    r.restaurant_id, 'falabella', r.card_type_id, v.loc_id,
    r.valid_days, r.discount_pct, r.discount_cap, r.discount_cap_is_unlimited, r.expiration_date, r.conditions, v.addr, r.d_lunes, r.d_martes, r.d_miercoles, r.d_jueves, r.d_viernes, r.d_sabado, r.d_domingo
FROM _vapiano_ref r
CROSS JOIN (VALUES
    ('Avenida Presidente Kennedy 5413, Las Condes', 'lcon'),
    ('Avenida Providencia 1984, Providencia', 'prov')
) AS v(addr, loc_id)
ON CONFLICT DO NOTHING;

DROP TABLE IF EXISTS _vapiano_ref;

-- Mamma Mia: Eliminar Lunes
DELETE FROM fact_offers
WHERE bank_id = 'falabella' AND valid_days = 'Lunes'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Mamma mia%' OR name ILIKE '%Mama Mia%');

-- Bar Santiago: Eliminar Martes
DELETE FROM fact_offers
WHERE bank_id = 'falabella' AND valid_days = 'Martes'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Bar Santiago%');

-- Fuku Mochi: Eliminar Miércoles (para que calcen en una sola lámina)
DELETE FROM fact_offers
WHERE bank_id = 'falabella' AND valid_days = 'Miércoles'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Fuku Mochi%');

-- Take a Wok: Eliminar Lun-Vie en Vivo Imperio
DELETE FROM fact_offers
WHERE bank_id = 'falabella' AND location_id = 'vimp'
AND valid_days IN ('Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes')
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Take a Wok%');

-- =============================================================================
-- FALABELLA: Eliminar ofertas y ubicaciones incorrectas
-- =============================================================================
DELETE FROM fact_offers
WHERE bank_id = 'falabella'
AND restaurant_id IN (
    SELECT restaurant_id FROM dim_restaurants
    WHERE name ILIKE '%Casa Barroso%'
       OR name ILIKE '%Mar Blanco%' OR name ILIKE '%Libre Salvaje%'
       OR name ILIKE '%Sublime%' 
       OR name ILIKE '%Citadelle%' 
       OR name = 'Dominga Bistró' 
);

-- Happy Box: Set Category to Antojo (Deshabilitado: Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo' WHERE name ILIKE '%Happy Box%';

-- =============================================================================
-- INTERNACIONAL
-- =============================================================================

-- Danubio Marzo -> Danubio Azul
UPDATE dim_restaurants SET name = 'Danubio Azul' WHERE name ILIKE '%Danubio Marzo%';

-- Barbazul (Internacional): Expandir de 1 ubicación a 10 sucursales
CREATE OR REPLACE TEMP TABLE _barbazul_ref AS
SELECT restaurant_id, card_type_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, conditions, expiration_date, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
FROM fact_offers
WHERE bank_id = 'internacional'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name = 'Barbazul');

DELETE FROM fact_offers
WHERE bank_id = 'internacional'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name = 'Barbazul');

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, conditions, address, expiration_date, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
SELECT
    md5(concat('internacional_barbazul_', v.addr, '_', r.valid_days, '_', r.card_type_id)),
    r.restaurant_id, 'internacional', r.card_type_id, v.loc_id,
    r.valid_days, r.discount_pct, r.discount_cap, r.discount_cap_is_unlimited, r.conditions, v.addr, r.expiration_date, r.d_lunes, r.d_martes, r.d_miercoles, r.d_jueves, r.d_viernes, r.d_sabado, r.d_domingo
FROM _barbazul_ref r
CROSS JOIN (VALUES
    ('Av Vitacura #9257', 'vita'),
    ('Av Apoquindo #7741', 'lcon'),
    ('Av Tobalaba 175', 'prov'),
    ('Jorge Washington #58', 'nuno'),
    ('Av Italia #1034', 'prov'),
    ('General Holley 2285', 'prov'),
    ('Av Apoquindo #7581', 'lcon'),
    ('Av Tobalaba #1155', 'prov'),
    ('Central #14408', 'rena'),
    ('Calle Constitución 241', 'prov')
) AS v(addr, loc_id)
ON CONFLICT DO NOTHING;

DROP TABLE IF EXISTS _barbazul_ref;

-- La Maestranza (Itaú): Expandir a Vitacura y Las Condes
CREATE OR REPLACE TEMP TABLE _maestranza_ref AS
SELECT restaurant_id, bank_id, card_type_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, conditions, source_url, image_url, expiration_date, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
FROM fact_offers
WHERE bank_id = 'itau'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Maestranza%');

DELETE FROM fact_offers
WHERE bank_id = 'itau'
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Maestranza%');

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, conditions, address, source_url, image_url, expiration_date, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
SELECT
    md5(concat('itau_maestranza_', v.addr, '_', r.valid_days, '_', r.card_type_id)),
    r.restaurant_id, 'itau', r.card_type_id, v.loc_id,
    r.valid_days, r.discount_pct, r.discount_cap, r.discount_cap_is_unlimited, r.conditions, v.addr, r.source_url, r.image_url, r.expiration_date, r.d_lunes, r.d_martes, r.d_miercoles, r.d_jueves, r.d_viernes, r.d_sabado, r.d_domingo
FROM _maestranza_ref r
CROSS JOIN (VALUES
    ('Presidente Kennedy N°9001, local 3265, Las Condes', 'lcon'),
    ('Vitacura 3708, Vitacura', 'vita')
) AS v(addr, loc_id)
ON CONFLICT (offer_id) DO NOTHING;

DROP TABLE IF EXISTS _maestranza_ref;

-- =============================================================================
-- GLOBAL OVERRIDES: Marcas que siempre deben ser Online / All locations
-- =============================================================================

-- Papa John's (Entel) - Promo 25% dcto Lunes a Viernes hasta fin de 2026
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES ('papajohns_manual_id', 'Papa Johns', 'PAPA JOHNS', 'Antojo')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap_is_unlimited, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes)
SELECT md5('papajohns_entel_override'), 
       COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%papa%john%' LIMIT 1), 'papajohns_manual_id'), 
       'entel', 'entel_general', 'all', 'Lunes a Viernes', 25, TRUE, '2026-12-31', 'Todos los locales (Delivery y Retiro)', 'Promo 25% dcto. Compra Mínima $15.000. No aplica en combos ni promociones ni Lanzamientos. Válido online, app y tiendas.', CURRENT_TIMESTAMP, TRUE, TRUE, TRUE, TRUE, TRUE
ON CONFLICT (offer_id) DO NOTHING;

-- Cava Morandé: Siempre Online en todos los bancos (User request)
UPDATE dim_restaurants SET category = 'Online' WHERE name ILIKE '%Cava Morand%';
UPDATE fact_offers SET location_id = 'all', address = 'Online' 
WHERE restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Cava Morand%');

-- Anima Cocktail Lab -> Restaurante
UPDATE dim_restaurants SET category = 'Restaurante' WHERE name ILIKE '%Anima cocktail%';

-- La Parrilla del Guaton Jerez -> Guaton Jerez
UPDATE dim_restaurants SET name = 'Guaton Jerez' WHERE name ILIKE '%Parrilla del Guaton Jerez%';

-- =============================================================================
-- SANTANDER
-- =============================================================================

-- Just Burger: consolidar a 'all'
DELETE FROM fact_offers 
WHERE bank_id = 'santander' 
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Just Burger%')
AND offer_id NOT IN (
    SELECT MIN(offer_id) FROM fact_offers 
    WHERE bank_id = 'santander' 
    AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Just Burger%')
);

UPDATE fact_offers 
SET location_id = 'all', address = 'Todos los locales'
WHERE bank_id = 'santander' 
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Just Burger%');

-- =============================================================================
-- RIPLEY
-- =============================================================================

-- Just Burger: solo Martes
DELETE FROM fact_offers 
WHERE bank_id = 'ripley' 
  AND valid_days != 'Martes'
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Just Burger%');

-- Rocket Burger: Iquique
UPDATE fact_offers SET location_id = 'iqui', address = 'Iquique'
WHERE bank_id = 'ripley' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Rocket%Burger%');

-- =============================================================================
-- LATE NIGHT OVERRIDES
-- =============================================================================

-- Categorias Antojo (Deshabilitado para locales boutique / locales no globales)
-- UPDATE dim_restaurants SET category = 'Antojo' WHERE name ILIKE '%Apoquindo%' OR name ILIKE '%Amelie%' OR name ILIKE '%Poga%' OR name ILIKE '%Ciao Amore%' OR name ILIKE '%Barquill%' OR name ILIKE '%Dilusso%' OR name ILIKE '%Dai!%' OR name ILIKE '%Caramel%' OR name ILIKE '%Adelina%';

-- Asignar explicitamente Tipo de Cocina post-procesamiento
UPDATE dim_restaurants SET cuisine_type = 'Pasteleria' WHERE name ILIKE '%Barquill%' OR name ILIKE '%Adelina%';
UPDATE dim_restaurants SET cuisine_type = 'Helado' WHERE name ILIKE '%Dilusso%' OR name ILIKE '%Dai!%';
UPDATE dim_restaurants SET cuisine_type = 'Chocolate' WHERE name ILIKE '%Caramel%';

-- Forzar Categoria Restaurante
UPDATE dim_restaurants SET category = 'Restaurante' 
WHERE name ILIKE '%Biergarten%' OR name ILIKE '%Enigma%' OR name ILIKE '%Don Martin Chiloe%' OR name ILIKE '%Ciros%';

-- Don Martin Chiloe: Castro
UPDATE fact_offers SET location_id = 'cast', address = 'Castro, Chiloé'
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Don Martin Chiloe%');

DELETE FROM fact_offers 
WHERE bank_id = 'falabella' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Don Martin Chiloe%')
  AND offer_id != (
    SELECT MIN(offer_id) FROM fact_offers 
    WHERE bank_id = 'falabella' 
      AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Don Martin Chiloe%')
  );

-- Enigma real offer
INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap_is_unlimited, expiration_date, address, source_url, scraped_at, d_viernes)
SELECT md5('enigma_falabella_override'),
       (SELECT restaurant_id FROM dim_restaurants WHERE name = 'Enigma' LIMIT 1),
       'falabella', 'falabella_cmr', 'lare', 'Viernes', 40, TRUE, DATE '2026-04-29',
       'Avenida Larrain 5941, La Reina',
       'https://www.bancofalabella.cl/descuentos/detalle/enigma',
       CURRENT_TIMESTAMP, TRUE
ON CONFLICT (offer_id) DO NOTHING;

-- =============================================================================
-- MANUAL OVERRIDES (April/May 2026)
-- =============================================================================

-- Caramel (Banco Internacional) - 20% dcto Todos los días (Abril-Mayo 2026)
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
VALUES ('caramel_manual_id', 'Caramel', 'CARAMEL', 'Antojo', 'Chocolate')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap_is_unlimited, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
SELECT md5('caramel_internacional_override'), 'caramel_manual_id', 'internacional', 'internacional_credito', 'all', 'Todos los días', 20, TRUE, '2026-05-31', 'Online', '20% dcto en Caramel. Válido desde el 01/04/2026 hasta el 31/05/2026.', CURRENT_TIMESTAMP, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE
ON CONFLICT (offer_id) DO NOTHING;

-- Papa John's (Entel) - Promo 25% dcto Domingos hasta 27/12/2026
INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap_is_unlimited, expiration_date, address, conditions, scraped_at, d_domingo)
SELECT md5('papajohns_entel_domingos_override'), 
       COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%papa%john%' LIMIT 1), 'papajohns_manual_id'), 
       'entel', 'entel_general', 'all', 'Domingos', 25, TRUE, '2026-12-27', 'Todos los locales (Delivery y Retiro)', 'Promo 25% dcto los Domingos. Válido hasta el 27/12/2026.', CURRENT_TIMESTAMP, TRUE
ON CONFLICT (offer_id) DO NOTHING;

-- Local Burguer (Entel) - 25% dcto Domingo a Martes hasta 31/12/2026
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
VALUES ('local_burguer_manual_id', 'Local Burguer', 'LOCAL BURGUER', 'Restaurante', 'Burger')
ON CONFLICT (restaurant_id) DO UPDATE SET category = EXCLUDED.category, cuisine_type = EXCLUDED.cuisine_type;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap_is_unlimited, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
SELECT md5('local_burguer_entel_override'), 'local_burguer_manual_id', 'entel', 'entel_general', 'all', 'Domingo a Martes', 25, TRUE, '2026-12-31', 'Online / Presencial', '25% dcto en Local Burguer de Domingo a Martes.', CURRENT_TIMESTAMP, TRUE, TRUE, FALSE, FALSE, FALSE, FALSE, TRUE
ON CONFLICT (offer_id) DO NOTHING;

-- Override for Carmine - ensure it appears on Tuesdays
UPDATE fact_offers SET 
    d_martes = TRUE 
WHERE bank_id = 'falabella' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%carmine%')
  AND valid_days ILIKE '%martes%';

-- Temporary Override for Dunkin (Banco Chile) - Hide on Tuesdays this week only
DELETE FROM fact_offers
WHERE bank_id = 'bancochile' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%dunkin%')
  AND valid_days ILIKE '%martes%';

-- Override Expiration Dates for Banco Estado Fast Food (Doggis, Barrio Chicken, Juan Maestro, Papa Johns)
UPDATE fact_offers SET 
    expiration_date = '2026-12-31'
WHERE bank_id = 'bancoestado' 
  AND (
      restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%doggis%' OR name ILIKE '%barrio chicken%' OR name ILIKE '%juan maestro%') 
      OR restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%papa%john%')
  );

-- Banco Estado: Jueves de Abril (User request: set expiration and ensure Restaurante category)
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE restaurant_id IN (
    SELECT restaurant_id FROM fact_offers 
    WHERE bank_id = 'bancoestado' AND d_jueves = TRUE
);

UPDATE fact_offers 
SET expiration_date = '2026-04-30'
WHERE bank_id = 'bancoestado' 
  AND d_jueves = TRUE
  AND (expiration_date IS NULL OR expiration_date > '2026-04-30')
  AND CURRENT_DATE <= DATE '2026-04-30';

-- Tommy Beans (Entel) - 30% dcto (Expiró al 30/06/2026 - Limpiado según Regla 8)
DELETE FROM fact_offers WHERE offer_id = md5('tommy_beans_entel_override');

-- Entel - Burger King los miércoles 25% (Expiró al 30/04/2026 - Limpiado según Regla 8)
DELETE FROM fact_offers WHERE offer_id = md5('bk_entel_miercoles_override');

-- Entel - Doggis los miércoles 30% (Expiró al 30/04/2026 - Limpiado según Regla 8)
DELETE FROM fact_offers WHERE offer_id = md5('doggis_entel_miercoles_override');



-- Falabella - Eliminar Dulcería Apoquindo de la BD hasta fin de mes
DELETE FROM fact_offers
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Apoquindo%');

-- Falabella - Eliminar VOLKA hasta fin de mes
DELETE FROM fact_offers
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%VOLKA%');

-- Falabella - Fidelio set location to Reñaca y quitar expiración
UPDATE fact_offers
SET location_id = 'rena',
    expiration_date = NULL
WHERE bank_id = 'falabella' AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%fidelio%');

-- BCI/General - Fat Kid cambiar locación a Valparaíso
UPDATE fact_offers
SET location_id = 'valp'
WHERE restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Fat Kid%');

-- =============================================================================
-- RutPay - Overrides Manuales
-- =============================================================================

-- Falabella - Renombrar "Disfruta de tu beneficio en" → Esquina Tropera Coyhaique
UPDATE dim_restaurants
SET name = 'Esquina Tropera Coyhaique'
WHERE restaurant_id = '85f5d36bf8294b0ae4ef4f3cc7e5c64c';

-- RutPay - Papa John's 40% Miércoles (vence fin de mes)
DELETE FROM fact_offers WHERE offer_id = 'rutpay_papajohns_miercoles';
INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, conditions, expiration_date, d_miercoles)
VALUES (
    'rutpay_papajohns_miercoles',
    '123b8a1fe86b471507ec99c5b2429f54',
    'rutpay',
    'rutpay_general',
    'all',
    'Miércoles',
    40,
    '40% dcto en Papa Johns con RutPay los Miércoles. Válido hasta el 30/04/2026.',
    '2026-04-30',
    TRUE
);

-- =============================================================================
-- Overrides de Tipo de Cocina (cuisine_type) - Sin fecha de expiración
-- =============================================================================

-- Dulcería Apoquindo → Pastelería
UPDATE dim_restaurants SET cuisine_type = 'Pasteleria'
WHERE name ILIKE '%Dulceria Apoquindo%' OR name ILIKE '%Dulcería Apoquindo%';

-- Amelie K / Pastelería Amelie → Pastelería
UPDATE dim_restaurants SET cuisine_type = 'Pasteleria'
WHERE name ILIKE '%Amelie%';

-- Poga → Heladería
UPDATE dim_restaurants SET cuisine_type = 'Heladeria'
WHERE name ILIKE '%Poga%';

-- Barrio Chicken → siempre Antojo (no Restaurante)
UPDATE dim_restaurants SET category = 'Antojo'
WHERE name ILIKE '%Barrio Chick%';

-- Falabella - Renombrar "La Tabla Borderio" → "La Tabla" (Borderio es el mall)
UPDATE dim_restaurants SET name = 'La Tabla'
WHERE name ILIKE '%La Tabla Borderio%';

-- Cakao → siempre Antojo (Deshabilitado: Chocolatería boutique / Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo'
-- WHERE name ILIKE '%Cakao%';

-- Falabella MCCOMBODELMES (McDonalds) → Antojo and proper name
UPDATE dim_restaurants SET category = 'Antojo', name = 'McDonald''s'
WHERE name ILIKE '%MCCOMBODELMES%';

-- Pulmay, Fratello, Augusta, La sanguchera del barrio → siempre Restaurante (no Antojo)
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%Pulmay%' OR name ILIKE '%Fratello%' OR name ILIKE '%Augusta Bar%' OR name ILIKE '%La sanguchera del barrio%';

-- Rossie la Loca, Sanbar → Restaurante (no Antojo)
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%Rossie%' OR name ILIKE '%Sanbar%';

-- =============================================================================
-- ANTOJOS: NORMALIZACIÓN Y LIMPIEZA DE MARCAS
-- =============================================================================
-- Reclasificar Restaurantes de lujo/cervecerías erróneamente en Antojo
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%Carnal%' 
   OR name ILIKE '%Kunstmann%' 
   OR name ILIKE '%Dominga Bistr%' 
   OR name ILIKE '%zafr%'
   OR name ILIKE '%Carmine%';

-- Normalizar nombres con prefijos o variantes de cadenas de comida rápida / antojos
UPDATE dim_restaurants SET name = 'McDonald''s', normalized_name = 'MCDONALDS'
WHERE name ILIKE '%App McDonald%' OR name ILIKE '%McDonald%';

UPDATE dim_restaurants SET name = 'Starbucks', normalized_name = 'STARBUCKS'
WHERE name ILIKE '%Descuento%Starbucks%' OR name ILIKE '%Starbucks%';

UPDATE dim_restaurants SET name = 'Doggis', normalized_name = 'DOGGIS'
WHERE name ILIKE '%Descuento%Doggis%' OR name ILIKE '%Doggis%';

UPDATE dim_restaurants SET name = 'Juan Maestro', normalized_name = 'JUANMAESTRO'
WHERE name ILIKE '%Descuento%Juan Maestro%' OR name ILIKE '%Juan Maestro%';

UPDATE dim_restaurants SET name = 'Papa Johns', normalized_name = 'PAPAJOHNS'
WHERE name ILIKE '%Papa Jhons%' OR name ILIKE '%Papa John%';

UPDATE dim_restaurants SET name = 'El Taller', normalized_name = 'ELTALLER'
WHERE name ILIKE '%Helader%a El Taller%' OR name ILIKE '%El Taller%';

UPDATE dim_restaurants SET name = 'Tere Young', normalized_name = 'TEREYOUNG'
WHERE name ILIKE '%Pasteler%a Tere Young%' OR name ILIKE '%Tere Young%';

UPDATE dim_restaurants SET name = 'DAI!', normalized_name = 'DAI'
WHERE name ILIKE '%DAI! Helader%a%' OR name = 'DAI!';

UPDATE dim_restaurants SET name = 'Poga', normalized_name = 'POGA'
WHERE name ILIKE '%POGA HELADER%A%' OR name ILIKE '%Poga%';

UPDATE dim_restaurants SET name = 'Buffalo Wafles', normalized_name = 'BUFFALOWAFLES'
WHERE name ILIKE '%Buffalo Wafles Online%' OR name ILIKE '%Buffalo Waffles%';

UPDATE dim_restaurants SET name = 'Le Vice', normalized_name = 'LEVICE'
WHERE name ILIKE '%Le Vice%';

UPDATE dim_restaurants SET name = 'Wendy''s', normalized_name = 'WENDYS'
WHERE name ILIKE '%Wendy%';

UPDATE dim_restaurants SET name = 'Dunkin''', normalized_name = 'DUNKIN'
WHERE name ILIKE '%Dunkin%';

-- Falabella Martes Antojos → forzar vencimiento fin de mes
-- UPDATE fact_offers SET expiration_date = DATE '2026-04-30'
-- WHERE bank_id = 'falabella' AND d_martes = true
--   AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE category = 'Antojo')
--   AND (expiration_date IS NULL OR expiration_date > DATE '2026-04-30');

/*
-- Porfirio → Ripley Restaurante 40% todos los días, sin fecha de vencimiento
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('PORFIRIO'), 'Porfirio', 'PORFIRIO', 'Restaurante')
ON CONFLICT DO UPDATE SET category = 'Restaurante';

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, conditions, valid_month, scraped_at,
    d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES
    (md5('ripley_porfirio_40_lunes'),    md5('PORFIRIO'), 'ripley', 'ripley_credito', 'all', 'Lunes',     40, 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, true,  false, false, false, false, false, false),
    (md5('ripley_porfirio_40_martes'),   md5('PORFIRIO'), 'ripley', 'ripley_credito', 'all', 'Martes',    40, 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, true,  false, false, false, false, false),
    (md5('ripley_porfirio_40_miercoles'),md5('PORFIRIO'), 'ripley', 'ripley_credito', 'all', 'Miércoles', 40, 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, true,  false, false, false, false),
    (md5('ripley_porfirio_40_jueves'),   md5('PORFIRIO'), 'ripley', 'ripley_credito', 'all', 'Jueves',    40, 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, true,  false, false, false),
    (md5('ripley_porfirio_40_viernes'),  md5('PORFIRIO'), 'ripley', 'ripley_credito', 'all', 'Viernes',   40, 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, true,  false, false),
    (md5('ripley_porfirio_40_sabado'),   md5('PORFIRIO'), 'ripley', 'ripley_credito', 'all', 'Sábado',    40, 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, false, true,  false),
    (md5('ripley_porfirio_40_domingo'),  md5('PORFIRIO'), 'ripley', 'ripley_credito', 'all', 'Domingo',   40, 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, false, false, false, false, false, true)
ON CONFLICT (offer_id) DO NOTHING;

-- Porfirio (Ripley) - Eliminar hasta el 30 de junio de 2026 (User request)
DELETE FROM fact_offers
WHERE bank_id = 'ripley'
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Porfirio%')
  AND CURRENT_DATE <= DATE '2026-06-30';
*/

-- Tommy Beans → Entel Antojo 30% los martes
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('TOMMYBEANS'), 'Tommy Beans', 'TOMMYBEANS', 'Antojo')
ON CONFLICT DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, conditions, valid_month, scraped_at,
    d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES
    (md5('entel_tommybeans_30_martes'), md5('TOMMYBEANS'), 'entel', 'entel_general', 'all', 'Martes', 30, 'Manual Insert', strftime(current_timestamp,'%B'), current_timestamp::VARCHAR, false, true, false, false, false, false, false)
ON CONFLICT (offer_id) DO NOTHING;

-- Terralomas → siempre Restaurante (no Antojo)
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%Terralomas%';

-- Expendio y Hitomi Tomi → siempre Restaurante (no Antojo)
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%Expendio%' OR name ILIKE '%Hitomi Tomi%';

-- AC Kitchen y Toro Bayo → siempre Restaurante (no Antojo)
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%AC Kitchen%' OR name ILIKE '%Toro Bayo%';

-- Tommy Beans → siempre Antojo (tiene doble entrada en dim_restaurants por normalización distinta)
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Mexicana'
WHERE name ILIKE '%Tommy Beans%';

-- Mr Pretzels → siempre Antojo (importa con/sin 's')
UPDATE dim_restaurants SET category = 'Antojo'
WHERE name ILIKE '%Pretzel%';

-- Dulcería Frutillar → siempre Antojo (Deshabilitado: Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria'
-- WHERE name ILIKE '%Dulcer_a Frutillar%';

-- Coppelia → siempre Antojo / Pasteleria
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria'
WHERE name ILIKE '%Coppelia%';

-- Riva Acai → siempre Antojo (Deshabilitado: Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo'
-- WHERE name ILIKE '%Riva Acai%' OR name ILIKE '%Riva A%a%';

-- Ciao Amore → Heladeria
UPDATE dim_restaurants SET cuisine_type = 'Heladeria'
WHERE name ILIKE '%Ciao Amore%';

-- Cakao → Chocolateria, and rename any variation to "Cakao"
UPDATE dim_restaurants SET name = 'Cakao', normalized_name = 'CAKAO', cuisine_type = 'Chocolateria'
WHERE name ILIKE '%Cakao%';

-- =============================================================================
-- RUTADULCE SCOTIABANK (Antojos)
-- =============================================================================
UPDATE dim_restaurants SET category = 'Antojo'
WHERE name ILIKE '%La Punta%' 
   OR name ILIKE '%La Quequer_a%' 
   OR name ILIKE '%Felipe Didier%' 
   OR name ILIKE '%Hojaldes%'
   OR name ILIKE '%Tavelli%'
   OR name ILIKE '%Buffalo Waffles%'
   OR name ILIKE '%Buffalo Wafles%';

-- =============================================================================
-- FALABELLA MANUAL URL CATEGORY FIXES
-- =============================================================================
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%Enigma%' 
   OR name ILIKE '%Ciros%'
   OR name ILIKE '%Dynos%'
   OR name ILIKE '%Don Martin%'
   OR name ILIKE '%Boreal Bar%'
   OR name ILIKE '%Esquina Tropera%'
   OR name ILIKE '%Biergarten Tropera%'
   OR name ILIKE '%Barros Negros%'
   OR name ILIKE '%Fidelio%';

-- Nolia (BICE) → siempre Restaurante
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%Nolia%';

-- =============================================================================
-- FALABELLA ANTOJOS DAY FIXES (Mayo 2026)
-- =============================================================================
-- Papa Johns: solo martes (no lunes)
DELETE FROM fact_offers 
WHERE bank_id = 'falabella' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Papa John%')
  AND valid_days = 'Lunes';

-- Biancolatte: solo martes (no lunes)
DELETE FROM fact_offers 
WHERE bank_id = 'falabella' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Biancolat%')
  AND valid_days = 'Lunes';

-- Leonidas: eliminar de falabella (no es antojo de mayo)
DELETE FROM fact_offers 
WHERE bank_id = 'falabella' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Leonidas%')
  AND CURRENT_DATE <= DATE '2026-05-31';

-- Mr Pretzel: eliminar martes (hasta 31 de mayo)
DELETE FROM fact_offers 
WHERE bank_id = 'falabella' 
  AND d_martes = TRUE
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Pretzel%')
  AND CURRENT_DATE <= DATE '2026-05-31';

-- Tommy Beans: eliminar miercoles (hasta 31 de mayo)
DELETE FROM fact_offers 
WHERE bank_id = 'falabella' 
  AND d_miercoles = TRUE
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Tommy Beans%')
  AND CURRENT_DATE <= DATE '2026-05-31';

-- McDonald's: eliminar miercoles (hasta 31 de mayo)
DELETE FROM fact_offers 
WHERE bank_id = 'falabella' 
  AND d_miercoles = TRUE
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%McDonald%')
  AND CURRENT_DATE <= DATE '2026-05-31';

-- Fagotto → siempre Antojo
UPDATE dim_restaurants SET category = 'Antojo'
WHERE name ILIKE '%Fagotto%';

-- La Fête Chocolat: 20% los lunes en bancochile (el scraper trae discount_text N/A)
INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('bancochile_la_fete_chocolat_lunes'),
    'f7c2dd35979e611294419d24442307b0', 'bancochile', 'bancochile_visa', 'all', 'Lunes', 20, 20000, '2026-06-30', 'Todas las sucursales', '20% dto. los lunes en tiendas y online pagando con tus Tarjetas del Chile. Tope $20.000', CURRENT_TIMESTAMP::VARCHAR, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 20, valid_days = 'Lunes';

-- Eliminar Fain, A Las Rocas y Vinopolis de BICE
DELETE FROM fact_offers 
WHERE bank_id = 'bice' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Fain%' OR name ILIKE '%Rocas%' OR name ILIKE '%Vinopolis%');

-- =============================================================================
-- TEMPORARY OVERRIDES (válido hasta 2026-05-03)
-- =============================================================================

-- Eliminar Kevin Bacon / Kevin and Bacon hasta este sábado
DELETE FROM fact_offers
WHERE restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Kevin%Bacon%')
  AND CURRENT_DATE <= DATE '2026-05-03';

-- Eliminar The Elephant Coffee hasta este sábado
DELETE FROM fact_offers
WHERE restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Elephant%Coffee%')
  AND CURRENT_DATE <= DATE '2026-05-03';

-- Cuerovaca (BICE) - 40% dcto Viernes, Vitacura, tope $40.000, tarjeta de crédito
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('CUEROVACA'), 'Cuerovaca', 'CUEROVACA', 'Restaurante')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, discount_cap, discount_cap_is_unlimited, expiration_date, address, conditions, scraped_at, d_viernes)
VALUES (
    md5('bice_cuerovaca_viernes_override'),
    md5('CUEROVACA'),
    'bice',
    'bice_credito',
    'vita',
    'Viernes',
    40,
    40000,
    FALSE,
    '2026-05-03',
    'Vitacura',
    '40% dcto en Cuerovaca con tarjeta de crédito BICE. Tope $40.000.',
    CURRENT_TIMESTAMP::VARCHAR,
    TRUE
)
ON CONFLICT (offer_id) DO NOTHING;

-- Falabella: Viernes → forzar CMR (scraper trae tarjeta incorrecta)
UPDATE fact_offers SET card_type_id = 'falabella_cmr'
WHERE bank_id = 'falabella' AND d_viernes = TRUE;

-- =============================================================================
-- COPEC PAY MANUAL OFFERS (hasta 2026-05-31)
-- =============================================================================

-- Cencosud: Antojos vencieron el 30 de abril
DELETE FROM fact_offers 
WHERE bank_id = 'cencosud' 
AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE category = 'Antojo');

-- Mamasole (Expiring 2026-05-31)
-- INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
-- VALUES (md5('MAMASOLE'), 'Mamasole', 'MAMASOLE', 'Antojo', 'Pizza')
-- ON CONFLICT (restaurant_id) DO NOTHING;
-- 
-- INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
-- VALUES (
--     md5('copec_pay_mamasole_override'),
--     md5('MAMASOLE'), 'copec_pay', 'copec_pay_general', 'stgo', 'Todos los días', 30, '2026-05-31', 'Santiago', '30% dcto en Mamasole pagando con Copec Pay', CURRENT_TIMESTAMP::VARCHAR, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE
-- ) ON CONFLICT (offer_id) DO NOTHING;

-- Chachan (Expiring 2026-05-31)
-- INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
-- VALUES (md5('CHACHAN'), 'Chachan', 'CHACHAN', 'Antojo', 'Burger')
-- ON CONFLICT (restaurant_id) DO NOTHING;
-- 
-- INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
-- VALUES (
--     md5('copec_pay_chachan_override'),
--     md5('CHACHAN'), 'copec_pay', 'copec_pay_general', 'stgo', 'Todos los días', 30, '2026-05-31', 'Santiago', '30% dcto en Chachan pagando con Copec Pay', CURRENT_TIMESTAMP::VARCHAR, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE
-- ) ON CONFLICT (offer_id) DO NOTHING;

-- Mr Sushi (Expiring 2026-05-31)
-- INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
-- VALUES (md5('MR SUSHI'), 'Mr Sushi', 'MR SUSHI', 'Antojo', 'Sushi')
-- ON CONFLICT (restaurant_id) DO NOTHING;
-- 
-- INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
-- VALUES (
--     md5('copec_pay_mr_sushi_override'),
--     md5('MR SUSHI'), 'copec_pay', 'copec_pay_general', 'stgo', 'Todos los días', 30, '2026-05-31', 'Santiago', '30% dcto en Mr Sushi pagando con Copec Pay', CURRENT_TIMESTAMP::VARCHAR, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE
-- ) ON CONFLICT (offer_id) DO NOTHING;

-- =============================================================================
-- ELIMINAR TODOS LOS COPEC PAY (Deshabilitado: ahora se usa copec_pay_scraper.py)
-- =============================================================================
-- DELETE FROM fact_offers WHERE bank_id = 'copec_pay';


-- =============================================================================
-- RELATIVO COPEC PAY (Deshabilitado ya que eliminamos Copec Pay)
-- =============================================================================
-- UPDATE fact_offers 
-- SET discount_pct = 30
-- WHERE bank_id = 'copec_pay' 
--   AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Relativo%');

-- =============================================================================
-- BANCO DE CHILE MANUAL OVERRIDES
-- =============================================================================
-- Marley Coffee: solo martes
UPDATE fact_offers
SET valid_days = 'Martes'
WHERE bank_id = 'bancochile' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Marley%');

DELETE FROM fact_offers 
WHERE bank_id = 'bancochile' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Marley%')
  AND valid_days != 'Martes';

-- Buffet Express: de lunes a miercoles
DELETE FROM fact_offers 
WHERE bank_id = 'bancochile' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Buffet Express%')
  AND valid_days NOT IN ('Lunes', 'Martes', 'Miércoles');

-- Jardín Ulriksen: sólo domingos (User override request)
UPDATE dim_restaurants
SET name = 'Jardín Ulriksen',
    normalized_name = 'JARDIN ULRIKSEN'
WHERE name ILIKE '%Jardin%Ulriksen%' OR name ILIKE '%Jard%n%Ulriksen%';

UPDATE fact_offers
SET valid_days = 'Domingo',
    d_lunes = FALSE,
    d_martes = FALSE,
    d_miercoles = FALSE,
    d_jueves = FALSE,
    d_viernes = FALSE,
    d_sabado = FALSE,
    d_domingo = TRUE
WHERE bank_id = 'bancochile'
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Jardin%Ulriksen%' OR name ILIKE '%Jard%n%Ulriksen%');


-- =============================================================================
-- BANCO DE CHILE ANTOJOS (MAYO 2026)
-- =============================================================================

-- Barrio Chicken: eliminar los jueves (hasta 31 de mayo)
DELETE FROM fact_offers 
WHERE bank_id = 'bancochile' AND d_jueves = TRUE 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Barrio Chicken%')
  AND CURRENT_DATE <= DATE '2026-05-31';

-- Starbucks: eliminar los martes (hasta 31 de mayo)
DELETE FROM fact_offers 
WHERE bank_id = 'bancochile' AND d_martes = TRUE 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Starbuck%')
  AND CURRENT_DATE <= DATE '2026-05-31';

-- Velvet Bakery: eliminar los miercoles (hasta 31 de mayo)
DELETE FROM fact_offers 
WHERE bank_id = 'bancochile' AND d_miercoles = TRUE 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Velvet Bakery%')
  AND CURRENT_DATE <= DATE '2026-05-31';

-- Curacaribs: eliminar Vitacura (solo debe quedar Ruta 68)
DELETE FROM fact_offers 
WHERE bank_id = 'bancochile' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%CuracaRibs%')
  AND (location_id = 'vita' OR address ILIKE '%Vitacura%');

-- Curacaribs: forzar categoría Restaurante y locación Curacaví para Banco Chile
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%CuracaRibs%';

UPDATE fact_offers SET location_id = 'cvvi'
WHERE bank_id = 'bancochile' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%CuracaRibs%');

-- Mamut: 40% los martes (hasta 31 de mayo)
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('MAMUT'), 'Mamut', 'MAMUT', 'Antojo')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('bancochile_mamut_override_mayo'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Mamut%' LIMIT 1), md5('MAMUT')),
    'bancochile', 'bancochile_visa', 'all', 'Martes', 40, '2026-05-31', 'Todas las sucursales', '40% dcto en Mamut pagando con Banco de Chile los martes', CURRENT_TIMESTAMP::VARCHAR, FALSE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 40, valid_days = 'Martes', d_martes = TRUE, expiration_date = '2026-05-31';

-- Domino's Pizza: 40% los martes (hasta 31 de mayo)
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('DOMINOS_PIZZA'), 'Domino''s Pizza', 'DOMINOS PIZZA', 'Antojo')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('bancochile_dominos_override_mayo'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Domino%Pizza%' LIMIT 1), md5('DOMINOS_PIZZA')),
    'bancochile', 'bancochile_visa', 'all', 'Martes', 40, '2026-05-31', 'Todas las sucursales', '40% dcto en Domino''s Pizza pagando con Banco de Chile los martes', CURRENT_TIMESTAMP::VARCHAR, FALSE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 40, valid_days = 'Martes', d_martes = TRUE, expiration_date = '2026-05-31';

-- Barrio Chicken: 40% los viernes (hasta 31 de mayo)
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('BARRIO_CHICKEN'), 'Barrio Chicken', 'BARRIO CHICKEN', 'Antojo')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('bancochile_barriochicken_override_mayo'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Barrio Chicken%' LIMIT 1), md5('BARRIO_CHICKEN')),
    'bancochile', 'bancochile_visa', 'all', 'Viernes', 40, '2026-05-31', 'Todas las sucursales', '40% dcto en Barrio Chicken pagando con Banco de Chile los viernes', CURRENT_TIMESTAMP::VARCHAR, FALSE, FALSE, FALSE, FALSE, TRUE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 40, valid_days = 'Viernes', d_viernes = TRUE, expiration_date = '2026-05-31';

-- =============================================================================
-- ENTEL MANUAL OVERRIDES
-- =============================================================================
-- Domino's Pizza: 40% los domingos
INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('entel_dominos_pizza_override'),
    '46ac2244e451725fbc07334a5c1190c1', 'entel', 'entel_general', 'stgo', 'Domingo', 40, '2026-12-31', 'Santiago', '40% dcto en Domino''s Pizza pagando con Entel los domingos', CURRENT_TIMESTAMP::VARCHAR, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE, TRUE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 40, valid_days = 'Domingo', d_domingo = TRUE;

-- Starbucks: 30% los martes y miercoles (hasta 31 de mayo)
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('STARBUCKS'), 'Starbucks', 'STARBUCKS', 'Antojo')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('entel_starbucks_override_mayo'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Starbuck%' LIMIT 1), md5('STARBUCKS')),
    'entel', 'entel_general', 'all', 'Martes y Miércoles', 30, '2026-05-31', 'Todas las sucursales', '30% dcto en Starbucks pagando con Entel los martes y miércoles', CURRENT_TIMESTAMP::VARCHAR, FALSE, TRUE, TRUE, FALSE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 30, valid_days = 'Martes y Miércoles', d_martes = TRUE, d_miercoles = TRUE, expiration_date = '2026-05-31';

-- =============================================================================
-- FALABELLA MANUAL OVERRIDES (Ad-hoc)
-- =============================================================================
-- Cattedrale Cucina: 40% los martes con CMR en Villarrica hasta 31 de mayo
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('CATTEDRALE_CUCINA'), 'Cattedrale Cucina', 'CATTEDRALE CUCINA', 'Restaurante')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('falabella_cattedrale_cucina_override'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%cattedrale%' LIMIT 1), md5('CATTEDRALE_CUCINA')),
    'falabella', 'falabella_cmr', 'vill', 'Martes', 40, '2026-05-31', 'Villarrica', '40% dcto en Cattedrale Cucina pagando con CMR los martes', CURRENT_TIMESTAMP::VARCHAR, FALSE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 40, valid_days = 'Martes', d_martes = TRUE, expiration_date = '2026-05-31', location_id = 'vill', card_type_id = 'falabella_cmr';

-- Fidelio: 40% los jueves con Falabella en Reñaca hasta 31 de mayo
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('FIDELIO'), 'Fidelio', 'FIDELIO', 'Restaurante')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('falabella_fidelio_override_mayo'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Fidelio%' LIMIT 1), md5('FIDELIO')),
    'falabella', 'falabella_cmr', 'rena', 'Jueves', 40, '2026-05-31', 'Reñaca', '40% dcto en Fidelio pagando con Falabella los jueves', CURRENT_TIMESTAMP::VARCHAR, FALSE, FALSE, FALSE, TRUE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 40, valid_days = 'Jueves', d_jueves = TRUE, expiration_date = '2026-05-31';

-- =============================================================================
-- SECURITY MANUAL OVERRIDES
-- =============================================================================
-- Dulces Issa -> siempre Antojo (Deshabilitado: Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria'
-- WHERE name ILIKE '%Dulces Issa%';

-- Hijo del Sol -> siempre Restaurante y arreglar día martes en Falabella
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE name ILIKE '%Hijo del Sol%';

UPDATE fact_offers SET d_martes = TRUE, valid_days = 'Martes'
WHERE bank_id = 'falabella' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Hijo del Sol%');

-- =============================================================================
-- BCI MANUAL OVERRIDES
-- =============================================================================
-- Papa John's: eliminar los miercoles
DELETE FROM fact_offers 
WHERE bank_id = 'bci' AND d_miercoles = TRUE 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Papa%John%');

-- =============================================================================
-- ITAU MANUAL OVERRIDES
-- =============================================================================
-- Rutpay: eliminar los miercoles
DELETE FROM fact_offers 
WHERE bank_id = 'itau' AND d_miercoles = TRUE 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Rutpay%');

-- Papa John's: eliminar los miercoles
DELETE FROM fact_offers 
WHERE bank_id = 'itau' AND d_miercoles = TRUE 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Papa%John%');

-- Mamut: eliminar los miercoles
DELETE FROM fact_offers 
WHERE bank_id = 'itau' AND d_miercoles = TRUE 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Mamut%');

-- Ambrosia Bistro MUT: cambiar por solo Margo en Itaú
UPDATE fact_offers
SET restaurant_id = (SELECT restaurant_id FROM dim_restaurants WHERE name = 'Margo' LIMIT 1)
WHERE bank_id = 'itau'
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Ambrosia%Bistro%' OR name ILIKE '%Ambros%a%Bistr%');


-- =============================================================================
-- RIPLEY MANUAL OVERRIDES
-- =============================================================================
-- PASO 1: Forzar TODOS los restaurantes de Ripley a "Restaurante" por defecto
UPDATE dim_restaurants SET category = 'Restaurante'
WHERE restaurant_id IN (
    SELECT DISTINCT restaurant_id FROM fact_offers WHERE bank_id = 'ripley'
);

-- Kunstmann Craftbar: expiración 31/05/2026
UPDATE fact_offers SET expiration_date = '2026-05-31'
WHERE bank_id = 'ripley' 
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Kunstmann%');

-- PASO 2: Re-forzar los que SÍ son Antojo en Ripley
UPDATE dim_restaurants SET category = 'Antojo'
WHERE restaurant_id IN (
    SELECT DISTINCT restaurant_id FROM fact_offers WHERE bank_id = 'ripley'
)
AND (
    name ILIKE '%Coppelia%'
    OR name ILIKE '%Burger King%'
    OR name ILIKE '%Bozzo%'
    OR name ILIKE '%Fika%'
    OR name ILIKE '%Casta_o%'
    OR name ILIKE '%Just Burger%'
    OR name ILIKE '%Papa John%'
    OR name ILIKE '%Philia%'
    OR name ILIKE '%Mamut%'
    OR name ILIKE '%Marley Coffee%'
    OR name ILIKE '%Barrio Chicken%'
    OR name ILIKE '%McDonald%'
    OR name ILIKE '%KFC%'
    OR name ILIKE '%Doggis%'
    OR name ILIKE '%Domino%'
    OR name ILIKE '%Dunkin%'
    OR name ILIKE '%Starbuck%'
    OR name ILIKE '%Subway%'
    OR name ILIKE '%Tommy Beans%'
    OR name ILIKE '%Mr Pretzel%'
    OR name ILIKE '%Pizza Hut%'
    OR name ILIKE '%Taco Bell%'
    OR name ILIKE '%Juan Maestro%'
    OR name ILIKE '%China Wok%'
    OR name ILIKE '%Velvet Bakery%'
    OR name ILIKE '%Little Caesar%'
    OR name ILIKE '%Chicken Factory%'
    OR name ILIKE '%Savory%'
    OR name ILIKE '%Yogen Fruz%'
    OR name ILIKE '%Tarragona%'
);

-- Re-forzar categoría Antojo para locales de comida rápida / delivery independientes del banco (expira a fin de mes)
UPDATE dim_restaurants 
SET category = 'Antojo'
WHERE (
    name ILIKE '%Tarragona%'
    OR name ILIKE '%Burger King%'
    OR name ILIKE '%Just Burger Online%'
)
AND CURRENT_DATE <= DATE '2026-11-30';

-- Burger King: 40% los martes (hasta 31 de mayo)
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('BURGER_KING'), 'Burger King', 'BURGER KING', 'Antojo')
ON CONFLICT (restaurant_id) DO NOTHING;

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('ripley_burgerking_override_mayo'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Burger%King%' LIMIT 1), md5('BURGER_KING')),
    'ripley', 'ripley_credito', 'all', 'Martes', 40, '2026-05-31', 'Todas las sucursales', '40% dcto en Burger King pagando con Ripley los martes', CURRENT_TIMESTAMP::VARCHAR, FALSE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 40, valid_days = 'Martes', d_martes = TRUE, expiration_date = '2026-05-31';

-- Dunkin' Donuts (Banco de Chile) - 30% los lunes (Antojo)
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('DUNKIN'), 'Dunkin'' Donuts', 'DUNKIN DONUTS', 'Antojo')
ON CONFLICT (restaurant_id) DO UPDATE SET category = 'Antojo';

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('bancochile_dunkin_override_lunes'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Dunkin%' LIMIT 1), md5('DUNKIN')),
    'bancochile', 'bancochile_general', 'all', 'Lunes', 30, NULL, 'Todas las sucursales', '30% dcto en Dunkin'' Donuts pagando con Banco de Chile los lunes', CURRENT_TIMESTAMP::VARCHAR, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 30, valid_days = 'Lunes', d_lunes = TRUE, d_martes = FALSE, d_miercoles = FALSE, d_jueves = FALSE, d_viernes = FALSE, d_sabado = FALSE, d_domingo = FALSE, expiration_date = NULL;

-- Wendy's (Banco de Chile) - 30% los lunes (Antojo)
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category)
VALUES (md5('WENDYS'), 'Wendy''s', 'WENDYS', 'Antojo')
ON CONFLICT (restaurant_id) DO UPDATE SET category = 'Antojo';

INSERT INTO fact_offers (offer_id, restaurant_id, bank_id, card_type_id, location_id, valid_days, discount_pct, expiration_date, address, conditions, scraped_at, d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo)
VALUES (
    md5('bancochile_wendys_override_lunes'),
    COALESCE((SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%Wendy%' LIMIT 1), md5('WENDYS')),
    'bancochile', 'bancochile_general', 'all', 'Lunes', 30, NULL, 'Todas las sucursales', '30% dcto en Wendy''s pagando con Banco de Chile los lunes', CURRENT_TIMESTAMP::VARCHAR, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE
) ON CONFLICT (offer_id) DO UPDATE SET discount_pct = 30, valid_days = 'Lunes', d_lunes = TRUE, d_martes = FALSE, d_miercoles = FALSE, d_jueves = FALSE, d_viernes = FALSE, d_sabado = FALSE, d_domingo = FALSE, expiration_date = NULL;

-- Ensure categories are Antojo for both
UPDATE dim_restaurants SET category = 'Antojo' WHERE name ILIKE '%Dunkin%' OR name ILIKE '%Wendy%';

-- =============================================================================
-- PASO FINAL: Limpieza Global de Basura
-- =============================================================================
-- Se hace aquí al final para evitar errores de Foreign Key Constraint si algún scraper 
-- intentó insertar fact_offers de estos "restaurantes" basura.
DELETE FROM fact_offers 
WHERE restaurant_id IN (
    SELECT restaurant_id FROM dim_restaurants 
    WHERE name ILIKE '%RESTOFANS%' 
       OR name ILIKE '%PedidosYa%' 
       OR name ILIKE '%La Pesca de los Mekis%' 
       OR name ILIKE '%Sacacorchos%'
       OR name ILIKE '%la Ruta del Sabor%'
       OR name ILIKE '%Jackie Guiloff%'
       OR name ILIKE '%Penguin%'
       OR name ILIKE '%Perry Ellis%'
       OR name ILIKE '%Trial%'
       OR name ILIKE '%Salones VIP%'
       OR name ILIKE '%Transvip%'
);

-- Commented out to avoid DuckDB transactional foreign key constraint check limitations
-- DELETE FROM dim_restaurants 
-- WHERE name ILIKE '%RESTOFANS%' 
--    OR name ILIKE '%PedidosYa%' 
--    OR name ILIKE '%La Pesca de los Mekis%' 
--    OR name ILIKE '%Sacacorchos%'
--    OR name ILIKE '%la Ruta del Sabor%'
--    OR name ILIKE '%Jackie Guiloff%'
--    OR name ILIKE '%Penguin%'
--    OR name ILIKE '%Perry Ellis%'
--    OR name ILIKE '%Trial%';


-- =============================================================================
-- FALLBACK EXPIRATION DATES: Cuando venga null, asignar el último día del mes
-- =============================================================================
UPDATE fact_offers
SET expiration_date = (
    CASE 
        WHEN month(scraped_at) = 1 THEN make_date(year(scraped_at), 1, 31)
        WHEN month(scraped_at) = 2 THEN 
            CASE WHEN (year(scraped_at) % 4 = 0 AND (year(scraped_at) % 100 != 0 OR year(scraped_at) % 400 = 0)) THEN make_date(year(scraped_at), 2, 29) ELSE make_date(year(scraped_at), 2, 28) END
        WHEN month(scraped_at) = 3 THEN make_date(year(scraped_at), 3, 31)
        WHEN month(scraped_at) = 4 THEN make_date(year(scraped_at), 4, 30)
        WHEN month(scraped_at) = 5 THEN make_date(year(scraped_at), 5, 31)
        WHEN month(scraped_at) = 6 THEN make_date(year(scraped_at), 6, 30)
        WHEN month(scraped_at) = 7 THEN make_date(year(scraped_at), 7, 31)
        WHEN month(scraped_at) = 8 THEN make_date(year(scraped_at), 8, 31)
        WHEN month(scraped_at) = 9 THEN make_date(year(scraped_at), 9, 30)
        WHEN month(scraped_at) = 10 THEN make_date(year(scraped_at), 10, 31)
        WHEN month(scraped_at) = 11 THEN make_date(year(scraped_at), 11, 30)
        WHEN month(scraped_at) = 12 THEN make_date(year(scraped_at), 12, 31)
    END
)
WHERE expiration_date IS NULL;


-- =============================================================================
-- FALLBACK SOURCE URLS: Rellena URLs vacías con las páginas principales por banco
-- =============================================================================
UPDATE fact_offers
SET source_url = CASE 
    WHEN bank_id = 'bancoestado' THEN 'https://www.bancoestado.cl/content/bancoestado-public/cl/es/home/home/todosuma---bancoestado-personas/un-mes-de-sabores---bancoestado-personas.html#/'
    WHEN bank_id = 'internacional' THEN 'https://beneficios.internacional.cl/c/restaurantes'
    WHEN bank_id = 'ripley' THEN 'https://www.bancoripley.cl/beneficios-y-promociones'
    WHEN bank_id = 'entel' THEN 'https://www.entel.cl/beneficios/descuentos'
    WHEN bank_id = 'bice' THEN 'https://www.bancobice.cl/personas/beneficios'
    WHEN bank_id = 'copec' OR bank_id = 'copec_pay' THEN 'https://www.copec.cl/'
    WHEN bank_id = 'cencosud' THEN 'https://www.tarjetacencosud.cl/'
    WHEN bank_id = 'bancochile' THEN 'https://portales.bancochile.cl/personas/beneficios'
    WHEN bank_id = 'santander' THEN 'https://www.santander.cl/beneficios'
    WHEN bank_id = 'bci' THEN 'https://www.bci.cl/beneficios'
    WHEN bank_id = 'itau' THEN 'https://www.itau.cl/personas/beneficios'
    WHEN bank_id = 'scotiabank' THEN 'https://www.scotiabank.cl/'
    ELSE source_url
END
WHERE source_url IS NULL OR TRIM(source_url) = '';


-- Excluir CuracaRibs de Santander (User request)
DELETE FROM fact_offers
WHERE bank_id = 'santander'
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%CuracaRibs%')
  AND CURRENT_DATE <= DATE '2026-07-31';


-- Excluir QB Restaurant Bar de Banco de Chile (User request)
DELETE FROM fact_offers
WHERE bank_id = 'bancochile'
  AND restaurant_id IN (SELECT restaurant_id FROM dim_restaurants WHERE name ILIKE '%QB Restaurant Bar%')
  AND CURRENT_DATE <= DATE '2026-07-31';

-- [GUI_EXPIRED_2026-07-31] Mr. Sushi y Kobo desactivados por cambio de mes
-- -- [GUI_START_684265b41d8c263c1069f02c9cfcf2a8]
-- -- META: {"offer_id": "684265b41d8c263c1069f02c9cfcf2a8", "type": "insert", "name": "Mr. Sushi", "category": "Antojo", "cuisine_type": "Sushi", "bank_id": "copec_pay", "discount_pct": 30, "expiration_date": "2026-07-31", "days": ["lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo"]}
-- INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
-- VALUES ('f4bfe69fdf5a66775266687c0c0228d9', 'Mr. Sushi', 'MRSUSHI', 'Antojo', 'Sushi')
-- ON CONFLICT (restaurant_id) DO UPDATE SET 
--     category = EXCLUDED.category, 
--     cuisine_type = COALESCE(EXCLUDED.cuisine_type, dim_restaurants.cuisine_type);
-- 
-- INSERT INTO fact_offers (
--     offer_id, restaurant_id, bank_id, card_type_id, location_id, 
--     valid_days, discount_pct, expiration_date, address, conditions, scraped_at,
--     d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
-- ) VALUES (
--     '684265b41d8c263c1069f02c9cfcf2a8',
--     'f4bfe69fdf5a66775266687c0c0228d9',
--     'copec_pay',
--     'copec_pay_general',
--     'all',
--     'Todos los días',
--     30,
--     DATE '2026-07-31',
--     'Santiago',
--     'Manual Insert GUI',
--     CURRENT_TIMESTAMP::VARCHAR,
--     TRUE, TRUE, TRUE,
--     TRUE, TRUE, TRUE, TRUE
-- ) ON CONFLICT (offer_id) DO UPDATE SET
--     valid_days = EXCLUDED.valid_days,
--     discount_pct = EXCLUDED.discount_pct,
--     expiration_date = EXCLUDED.expiration_date,
--     d_lunes = EXCLUDED.d_lunes, d_martes = EXCLUDED.d_martes, d_miercoles = EXCLUDED.d_miercoles,
--     d_jueves = EXCLUDED.d_jueves, d_viernes = EXCLUDED.d_viernes, d_sabado = EXCLUDED.d_sabado, d_domingo = EXCLUDED.d_domingo;
-- -- [GUI_END_684265b41d8c263c1069f02c9cfcf2a8]
-- 
-- -- [GUI_START_c989dd7a0689aebb770959ec928b3af7]
-- -- META: {"offer_id": "c989dd7a0689aebb770959ec928b3af7", "type": "insert", "name": "Kobo", "category": "Antojo", "cuisine_type": "Sushi", "bank_id": "copec_pay", "discount_pct": 30, "expiration_date": "2026-07-31", "days": ["lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo"]}
-- INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
-- VALUES ('91b5b8b6278030f6d9965dcc49704ed7', 'Kobo', 'KOBO', 'Antojo', 'Sushi')
-- ON CONFLICT (restaurant_id) DO UPDATE SET 
--     category = EXCLUDED.category, 
--     cuisine_type = COALESCE(EXCLUDED.cuisine_type, dim_restaurants.cuisine_type);
-- 
-- INSERT INTO fact_offers (
--     offer_id, restaurant_id, bank_id, card_type_id, location_id, 
--     valid_days, discount_pct, expiration_date, address, conditions, scraped_at,
--     d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
-- ) VALUES (
--     'c989dd7a0689aebb770959ec928b3af7',
--     '91b5b8b6278030f6d9965dcc49704ed7',
--     'copec_pay',
--     'copec_pay_general',
--     'all',
--     'Todos los días',
--     30,
--     DATE '2026-07-31',
--     'Santiago',
--     'Manual Insert GUI',
--     CURRENT_TIMESTAMP::VARCHAR,
--     TRUE, TRUE, TRUE,
--     TRUE, TRUE, TRUE, TRUE
-- ) ON CONFLICT (offer_id) DO UPDATE SET
--     valid_days = EXCLUDED.valid_days,
--     discount_pct = EXCLUDED.discount_pct,
--     expiration_date = EXCLUDED.expiration_date,
--     d_lunes = EXCLUDED.d_lunes, d_martes = EXCLUDED.d_martes, d_miercoles = EXCLUDED.d_miercoles,
--     d_jueves = EXCLUDED.d_jueves, d_viernes = EXCLUDED.d_viernes, d_sabado = EXCLUDED.d_sabado, d_domingo = EXCLUDED.d_domingo;
-- -- [GUI_END_c989dd7a0689aebb770959ec928b3af7]

-- [GUI_START_7c21207a34591cedd38fec22881933d0]
-- Deshabilitado: ahora Papa Johns se obtiene dinámicamente vía copec_pay_scraper.py
-- META: {"offer_id": "7c21207a34591cedd38fec22881933d0", "type": "insert", "name": "Papa Jhons", "category": "Antojo", "cuisine_type": "Pizza", "bank_id": "copec_pay", "discount_pct": 40, "expiration_date": "2026-12-31", "days": ["jueves"]}
-- INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
-- VALUES ('23e44aed2d5de0ef68970a887d1742ef', 'Papa Jhons', 'PAPAJHONS', 'Antojo', 'Pizza')
-- ON CONFLICT (restaurant_id) DO UPDATE SET 
--     category = EXCLUDED.category, 
--     cuisine_type = COALESCE(EXCLUDED.cuisine_type, dim_restaurants.cuisine_type);
-- 
-- INSERT INTO fact_offers (
--     offer_id, restaurant_id, bank_id, card_type_id, location_id, 
--     valid_days, discount_pct, expiration_date, address, conditions, scraped_at,
--     d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
-- ) VALUES (
--     '7c21207a34591cedd38fec22881933d0',
--     '23e44aed2d5de0ef68970a887d1742ef',
--     'copec_pay',
--     'copec_pay_general',
--     'all',
--     'Jueves',
--     40,
--     DATE '2026-12-31',
--     'Santiago',
--     'Manual Insert GUI',
--     CURRENT_TIMESTAMP::VARCHAR,
--     FALSE, FALSE, FALSE,
--     TRUE, FALSE, FALSE, FALSE
-- ) ON CONFLICT (offer_id) DO UPDATE SET
--     valid_days = EXCLUDED.valid_days,
--     discount_pct = EXCLUDED.discount_pct,
--     expiration_date = EXCLUDED.expiration_date,
--     d_lunes = EXCLUDED.d_lunes, d_martes = EXCLUDED.d_martes, d_miercoles = EXCLUDED.d_miercoles,
--     d_jueves = EXCLUDED.d_jueves, d_viernes = EXCLUDED.d_viernes, d_sabado = EXCLUDED.d_sabado, d_domingo = EXCLUDED.d_domingo;
-- [GUI_END_7c21207a34591cedd38fec22881933d0]

-- [GUI_START_806828a1eb436cce7058dbe513b585d8]
-- Deshabilitado: ahora Streat Burger se obtiene dinámicamente vía copec_pay_scraper.py
-- META: {"offer_id": "806828a1eb436cce7058dbe513b585d8", "type": "insert", "name": "Streat Burger", "category": "Antojo", "cuisine_type": "Burger", "bank_id": "copec_pay", "discount_pct": 40, "expiration_date": "2026-12-31", "days": ["jueves"]}
-- INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
-- VALUES ('5166af7e20050f760c30e07d21a67190', 'Streat Burger', 'STREATBURGER', 'Antojo', 'Burger')
-- ON CONFLICT (restaurant_id) DO UPDATE SET 
--     category = EXCLUDED.category, 
--     cuisine_type = COALESCE(EXCLUDED.cuisine_type, dim_restaurants.cuisine_type);
-- 
-- INSERT INTO fact_offers (
--     offer_id, restaurant_id, bank_id, card_type_id, location_id, 
--     valid_days, discount_pct, expiration_date, address, conditions, scraped_at,
--     d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
-- ) VALUES (
--     '806828a1eb436cce7058dbe513b585d8',
--     '5166af7e20050f760c30e07d21a67190',
--     'copec_pay',
--     'copec_pay_general',
--     'all',
--     'Jueves',
--     40,
--     DATE '2026-12-31',
--     'Santiago',
--     'Manual Insert GUI',
--     CURRENT_TIMESTAMP::VARCHAR,
--     FALSE, FALSE, FALSE,
--     TRUE, FALSE, FALSE, FALSE
-- ) ON CONFLICT (offer_id) DO UPDATE SET
--     valid_days = EXCLUDED.valid_days,
--     discount_pct = EXCLUDED.discount_pct,
--     expiration_date = EXCLUDED.expiration_date,
--     d_lunes = EXCLUDED.d_lunes, d_martes = EXCLUDED.d_martes, d_miercoles = EXCLUDED.d_miercoles,
--     d_jueves = EXCLUDED.d_jueves, d_viernes = EXCLUDED.d_viernes, d_sabado = EXCLUDED.d_sabado, d_domingo = EXCLUDED.d_domingo;
-- [GUI_END_806828a1eb436cce7058dbe513b585d8]


-- [GUI_START_papajohns_manual_id]
-- META: {"offer_id": "papajohns_manual_id", "type": "restaurant_update", "name": "Papa Johns", "category": "Antojo", "cuisine_type": "Pizza"}
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pizza' WHERE restaurant_id = 'papajohns_manual_id';
-- [GUI_END_papajohns_manual_id]

-- [GUI_START_cb611b9145c1b32e2370f42113661a13]
-- META: {"offer_id": "cb611b9145c1b32e2370f42113661a13", "type": "restaurant_update", "name": "La Quequería", "category": "Antojo", "cuisine_type": "Heladeria"}
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Heladeria' WHERE restaurant_id = 'cb611b9145c1b32e2370f42113661a13';
-- [GUI_END_cb611b9145c1b32e2370f42113661a13]

-- [GUI_START_d6ae783f0c059bb7cc5f4a4002662d8e]
-- META: {"offer_id": "d6ae783f0c059bb7cc5f4a4002662d8e", "type": "restaurant_update", "name": "Emporio La Rosa", "category": "Antojo", "cuisine_type": "Heladeria"}
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Heladeria' WHERE restaurant_id = 'd6ae783f0c059bb7cc5f4a4002662d8e';
-- [GUI_END_d6ae783f0c059bb7cc5f4a4002662d8e]

-- [GUI_START_715c5cf837598494ddda28bb3f7609a6]
-- Churromania deshabilitado (Restaurante local)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = '715c5cf837598494ddda28bb3f7609a6';
-- [GUI_END_715c5cf837598494ddda28bb3f7609a6]

-- [GUI_START_d2620d00ee6e71064816b190e9fdbbfc]
-- Chuck E Cheese deshabilitado (Restaurante / Entretenimiento)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pizza' WHERE restaurant_id = 'd2620d00ee6e71064816b190e9fdbbfc';
-- [GUI_END_d2620d00ee6e71064816b190e9fdbbfc]

-- [GUI_START_e5a57262e08b602a30c2b8adc66c195f]
-- Caffe Pascucci deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = 'e5a57262e08b602a30c2b8adc66c195f';
-- [GUI_END_e5a57262e08b602a30c2b8adc66c195f]

-- [GUI_START_54bd678a51eb3f8ee4dc2d9fe0b07758]
-- META: {"offer_id": "54bd678a51eb3f8ee4dc2d9fe0b07758", "type": "restaurant_update", "name": "Burger King", "category": "Antojo", "cuisine_type": "Burger"}
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Burger' WHERE restaurant_id = '54bd678a51eb3f8ee4dc2d9fe0b07758';
-- [GUI_END_54bd678a51eb3f8ee4dc2d9fe0b07758]

-- [GUI_START_183ea208924451efbc7024cc71f8c8e0]
-- META: {"offer_id": "183ea208924451efbc7024cc71f8c8e0", "type": "restaurant_update", "name": "Buffalo Waffles", "category": "Antojo", "cuisine_type": "Pasteleria"}
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = '183ea208924451efbc7024cc71f8c8e0';
-- [GUI_END_183ea208924451efbc7024cc71f8c8e0]

-- [GUI_START_d43bfe7b156aa96ee875727250c33af0]
-- META: {"offer_id": "d43bfe7b156aa96ee875727250c33af0", "type": "restaurant_update", "name": "Barrio Chicken", "category": "Antojo", "cuisine_type": "Pollo"}
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pollo' WHERE restaurant_id = 'd43bfe7b156aa96ee875727250c33af0';
-- [GUI_END_d43bfe7b156aa96ee875727250c33af0]

-- [GUI_START_9bd18a7d534f337ce9b17553687b391d]
-- Tavelli deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = '9bd18a7d534f337ce9b17553687b391d';
-- [GUI_END_9bd18a7d534f337ce9b17553687b391d]

-- [GUI_START_30ffe47f6d32eff78084acf152cc6b20]
-- Sbarro deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pizza' WHERE restaurant_id = '30ffe47f6d32eff78084acf152cc6b20';
-- [GUI_END_30ffe47f6d32eff78084acf152cc6b20]

-- [GUI_START_b5d2e1942dc1cd3cfa91614adf7148d2]
-- Rustik Coffee deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Cafe' WHERE restaurant_id = 'b5d2e1942dc1cd3cfa91614adf7148d2';
-- [GUI_END_b5d2e1942dc1cd3cfa91614adf7148d2]

-- [GUI_START_2a3c092a27ffc2384d510cc963ed20cd]
-- Pascucci deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Cafe' WHERE restaurant_id = '2a3c092a27ffc2384d510cc963ed20cd';
-- [GUI_END_2a3c092a27ffc2384d510cc963ed20cd]

-- [GUI_START_156cdb2c8a5e166f2e61478356aba748]
-- META: {"offer_id": "156cdb2c8a5e166f2e61478356aba748", "type": "restaurant_update", "name": "Mr pretzels", "category": "Antojo", "cuisine_type": "Pasteleria"}
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = '156cdb2c8a5e166f2e61478356aba748';
-- [GUI_END_156cdb2c8a5e166f2e61478356aba748]

-- [GUI_START_997b14722f1ebfae76220371c83074f1]
-- META: {"offer_id": "997b14722f1ebfae76220371c83074f1", "type": "restaurant_update", "name": "Barrio Chicken", "category": "Antojo", "cuisine_type": "Pollo"}
UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pollo' WHERE restaurant_id = '997b14722f1ebfae76220371c83074f1';
-- [GUI_END_997b14722f1ebfae76220371c83074f1]

-- [GUI_START_f5943441210d38c4d1bab8f2c9a86fba]
-- Bonappetit deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = 'f5943441210d38c4d1bab8f2c9a86fba';
-- [GUI_END_f5943441210d38c4d1bab8f2c9a86fba]

-- [GUI_START_b239a3a232af2b0abc8e19bcfbf24a86]
-- Dulceluna deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = 'b239a3a232af2b0abc8e19bcfbf24a86';
-- [GUI_END_b239a3a232af2b0abc8e19bcfbf24a86]

-- [GUI_START_bcb5bfdbd46fa3ca332682a96e6c1309]
-- Dulcentorno deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = 'bcb5bfdbd46fa3ca332682a96e6c1309';
-- [GUI_END_bcb5bfdbd46fa3ca332682a96e6c1309]

-- [GUI_START_eb4e6f2eb45a67e3dd065ec935968be2]
-- Hojaldes deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = 'eb4e6f2eb45a67e3dd065ec935968be2';
-- [GUI_END_eb4e6f2eb45a67e3dd065ec935968be2]

-- [GUI_START_309e76e4304a58cd086a08445d80c1b7]
-- Luccianos deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Heladeria' WHERE restaurant_id = '309e76e4304a58cd086a08445d80c1b7';
-- [GUI_END_309e76e4304a58cd086a08445d80c1b7]

-- [GUI_START_ecf9cf6adce04f3631067f7cfce5f853]
-- Stefano Nardini deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pizza' WHERE restaurant_id = 'ecf9cf6adce04f3631067f7cfce5f853';
-- [GUI_END_ecf9cf6adce04f3631067f7cfce5f853]

-- [GUI_START_d7c18c3b84fedb2fb4eac98fa43db7c9]
-- Havanna deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = 'd7c18c3b84fedb2fb4eac98fa43db7c9';
-- [GUI_END_d7c18c3b84fedb2fb4eac98fa43db7c9]

-- [GUI_START_fa9ee41540bd20861485bfb7bf896e44]
-- Lo Saldes deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Pasteleria' WHERE restaurant_id = 'fa9ee41540bd20861485bfb7bf896e44';
-- [GUI_END_fa9ee41540bd20861485bfb7bf896e44]

-- [GUI_START_ff8c7c2a79a24d5478aa16e0c689d066]
-- VOLKA deshabilitado (Restaurante)
-- UPDATE dim_restaurants SET category = 'Antojo', cuisine_type = 'Chocolate' WHERE restaurant_id = 'ff8c7c2a79a24d5478aa16e0c689d066';
-- [GUI_END_ff8c7c2a79a24d5478aa16e0c689d066]
