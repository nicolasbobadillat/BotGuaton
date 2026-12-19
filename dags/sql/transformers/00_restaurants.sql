-- Los DELETE de basura se movieron a zz_02_overrides.sql para evitar FK constraint errors en los otros bancos


-- Crear vista temporal con nombres normalizados de todos los sources
CREATE OR REPLACE TEMP VIEW all_titles AS
SELECT DISTINCT 
    -- Limpiar el nombre: quitar "Disfruta de tu beneficio en" y " - Descuento"
    COALESCE(NULLIF(regexp_replace(
        regexp_replace(
            regexp_replace(title, '^Disfruta de tu beneficio en ', '', 'i'),
            '\s*-\s*Descuento.*| - \d+% dcto', '', 'i'
        ),
        '^Restaurant(e)?\s+|\s+Restaurant(e)?$|^Pasteleria\s+|\s+Pasteleria$|^Heladeria\s+|\s+Heladeria$', '', 'i'
    ), ''), title) as title,
    upper(trim(regexp_replace(strip_accents(regexp_replace(regexp_replace(regexp_replace(title, '^Disfruta de tu beneficio en ', '', 'i'), '\s*-\s*Descuento.*| - \d+% dcto', '', 'i'), '^Restaurant(e)?\s+|\s+Restaurant(e)?$|^Pasteleria\s+|\s+Pasteleria$|^Heladeria\s+|\s+Heladeria$', '', 'i')), '[^a-zA-Z0-9]', '', 'g'))) as normalized_name,
    md5(upper(trim(regexp_replace(strip_accents(regexp_replace(regexp_replace(regexp_replace(title, '^Disfruta de tu beneficio en ', '', 'i'), '\s*-\s*Descuento.*| - \d+% dcto', '', 'i'), '^Restaurant(e)?\s+|\s+Restaurant(e)?$|^Pasteleria\s+|\s+Pasteleria$|^Heladeria\s+|\s+Heladeria$', '', 'i')), '[^a-zA-Z0-9]', '', 'g')))) as restaurant_id,
    -- Detectar si es cadena
    CASE 
        WHEN regexp_matches(upper(strip_accents(title)), '(MCDONALD|KFC|JUAN MAESTRO|CHINA WOK|WENDY|DOMINO|DUNKIN|SUSHI BLUES|VOLKA|YOGEN FRUZ|MELT|BURGER KING|DOGGIS|PAPA JOHN|PIZZA HUT|SUBWAY|TARRAGONA|LITTLE CAESAR|STARBUCKS|JUAN VALDE[ZS]|LOVDO|SAVORY|BOZZO|FORK|PEDRO JUAN|BOOST|POLLO STOP|FUKU MOCHI|BARRIO CHICKEN|MR PRETZEL|CHINA365|CHINA 365|JUST BURGER|TOMMY BEANS|PIZZA PIZZA|TACO BELL|BURGERBEEF|COPPELIA|MAMUT|MARLEY COFFEE|CASTANO|LEONIDAS|CARL.?S JR|LA FETE|BUFFET EXPRESS|BUFFALO WAFLES|BUFFALO WAFFLES|EMPORIO LA ROSA)') 
             AND title NOT ILIKE '%Cafeteria%Fete%'
        THEN TRUE 
        ELSE FALSE 
    END as is_chain,

    CASE 
        WHEN regexp_matches(upper(strip_accents(title)), '(CLINICA|DENTAL|ODONTOLOG|OPTICA|GIMNASIO|SPORTLIFE|GAES|CHRISTUS|XIAOMI|SAMSUNG|CLARO|ENTEL|MOVISTAR|PADEL|CONEY|RALLY KART|UNIVERSIDAD|BOOKSTORE|EDITORIAL|RENT A CAR|DESPACHO GRATIS|CINE PLANES|CINEPLANET|CINEPOLIS|ESTACIONAMIENTO|YALE|ZEISS|TRAVEL|VIÑA|COMPANION|CASHBACK|YOGA|STUDIO|BE-ELECTRIC|4GEEKS|ANWO|AUFBAU|ABASTIBLE|BENETTON|BONDUP|DECOFLAT|EDIFY|GLOWMED|HIFI|HOME LIFE|HOMEIN|IMPORTCLICK|KEYPA|LA SILLERIA|LEVEL STUDIO|MCPARKING|MATHLAND|MINATA|MOTOPLEX|NANOLIFE|NEVADA NOVIAS|OASI DI BELLEZZA|ORBEA|LUMON|SMART DEVICE|SMELLWELL|SOLAR|SPORTWAY|TRATUR|TUBSA|THE WALL|WFITNESS|CLEAN BEAUTY|MUSEUM|MUSEO|TEATRO|ECOOK|ECOPLEY|FLIXBUS|TRANSVIP|NOVEDADES|CANJE|BLACKOUT|CMR PUNTOS|VISA DAYS|ESPECIAL SCOTIA|ALIMENTOS Y BEBIDAS|DEPORTES Y WELLNESS|E-COMMERCE|ENTRETENCION|HOGAR|SALUD Y BELLEZA|TECNOLOGIA|VESTUARIO Y CALZADO|VIAJES|SKY COSTANERA|CORRIDA|CARRERA|TICKETERA|ESCAPADAS|CUPONERA|KTM|THERMOMIX|MUMBAI|CARVUK|SANTA RITA|RAPPI|PEDIDOSYA|UBER EATS)') THEN 'Otros'
        WHEN regexp_matches(upper(strip_accents(title)), '(MAGNOLIA BAR|MAGOLIA BAR|DURAN BAR DE CARNES|LORENZO LOUNGE|KROSSBAR|CARMINE|HIJO DEL SOL|CARNAL|KUNSTMANN|DOMINGA BISTRO|ZAFRAN)') THEN 'Restaurante'
        WHEN regexp_matches(upper(strip_accents(title)), '(AQUALITY|ECOOK|PARAMICAFE|DESCORCHA|YOYO TEA|YOYOTEA|FUNDO SOFRUCO|CAVA MORANDE|PIZKA|HELLO BEER|HELLOBEER|SACACORCHOS|HELLO WINE|HELLOWINE|CAV|LA VINOTECA TIENDA|CARNES PREMIUM|BOKA SUSHI)') THEN 'Online'
        -- Antojo: Solo cadenas masivas / globales y excepciones aprobadas (Mamut, China 365, China Wok, Buffet Express, Fork, Just Burger)
        -- Locales de barrio, gourmet y cadenas pequeñas (Gorilas, Local Burger, Streat Burger, X Burger, etc.) quedan como 'Restaurante'
        WHEN regexp_matches(upper(strip_accents(title)), '(MCDONALD|BURGER KING|WENDY|CARL.?S JR|JUST BURGER|PAPA JOHN|DOMINO|PIZZA HUT|MELT|LOVDO|LITTLE CAESAR|PIZZA PIZZA|DOGGIS|JUAN MAESTRO|SUBWAY|PEDRO JUAN|TOMMY\s*BEANS|TOMMYBEANS|KFC|TARRAGONA|POLLO STOP|BARRIO CHICKEN|STARBUCKS|DUNKIN|JUAN VALDE[ZS]|MARLEY COFFEE|CASTANO|YOGEN FRUZ|SAVORY|COPPELIA|EMPORIO LA ROSA|BUFFALO WAFLES|BUFFALO WAFFLES|BOOST|MR\s*PRETZEL|MR\.\s*PRETZELS|BOZZO|LA FETE|LEONIDAS|VARSOVIENNE|MAMUT|CHINA\s*365|CHINA365|CHINA WOK|BUFFET EXPRESS|FORK)') 
             AND title NOT ILIKE '%Cafeteria%Fete%'
        THEN 'Antojo'
        -- Si no matchea ningún patrón explícito → Restaurante por defecto
        ELSE 'Restaurante'
    END as category

FROM (
    -- Subquery with all sources
    SELECT * FROM (
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category FROM read_json_auto('{{JSON_BASE_PATH}}/bci.json', columns={'title': 'VARCHAR'}) t
        UNION
        SELECT CASE WHEN json_extract_string(row_to_json(t), '$.title') = '1213' THEN 'Doce Trece' ELSE json_extract_string(row_to_json(t), '$.title') END as title, NULL as category FROM read_json_auto('{{JSON_BASE_PATH}}/santander.json', columns={'title': 'VARCHAR'}) t WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
        UNION
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category FROM read_json_auto('{{JSON_BASE_PATH}}/bancochile.json', columns={'title': 'VARCHAR'}) t
        UNION
        SELECT
            CASE
                WHEN regexp_replace(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '\s+de\s+\d{1,2}:\d{2}\s*a\s*\d{1,2}:\d{2}(\s*hrs\.?)?\s*$', '', 'i'), '\s+[-–]\s+.*$', '') ILIKE 'krossbar%' THEN 'KrossBar'
                WHEN regexp_replace(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '\s+de\s+\d{1,2}:\d{2}\s*a\s*\d{1,2}:\d{2}(\s*hrs\.?)?\s*$', '', 'i'), '\s+[-–]\s+.*$', '') ILIKE 'kunstmann %' THEN 'Kunstmann'
                WHEN regexp_replace(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '\s+de\s+\d{1,2}:\d{2}\s*a\s*\d{1,2}:\d{2}(\s*hrs\.?)?\s*$', '', 'i'), '\s+[-–]\s+.*$', '') ILIKE 'kechua %' THEN 'Kechua'
                WHEN regexp_replace(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '\s+de\s+\d{1,2}:\d{2}\s*a\s*\d{1,2}:\d{2}(\s*hrs\.?)?\s*$', '', 'i'), '\s+[-–]\s+.*$', '') ILIKE 'club terraza %' THEN 'Club Terraza'
                WHEN regexp_replace(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '\s+de\s+\d{1,2}:\d{2}\s*a\s*\d{1,2}:\d{2}(\s*hrs\.?)?\s*$', '', 'i'), '\s+[-–]\s+.*$', '') ILIKE 'texas ribs %' THEN 'Texas Ribs'
                ELSE trim(regexp_replace(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '\s+de\s+\d{1,2}:\d{2}\s*a\s*\d{1,2}:\d{2}(\s*hrs\.?)?\s*$', '', 'i'), '\s+[-–]\s+.*$', ''))
            END as title,
            CAST(json_extract_string(row_to_json(t), '$.category') AS VARCHAR) as category 
        FROM read_json_auto('{{JSON_BASE_PATH}}/scotiabank.json', columns={'title': 'VARCHAR', 'category': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Visa Days%' 
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Especial Scotia%'
          AND lower(json_extract_string(row_to_json(t), '$.title')) NOT IN ('alimentos y bebidas', 'deportes y wellness', 'e-commerce', 'entretención', 'entretencion', 'hogar', 'otros', 'salud y belleza', 'tecnología', 'tecnologia', 'vestuario y calzado', 'viajes')
        UNION
        -- Falabella: excluir paquetes "Especial Verano/Invierno", "Novedades" y manejar títulos genéricos
        SELECT 
            CASE 
                WHEN json_extract_string(row_to_json(t), '$.url') ILIKE '%/enigma%' THEN 'Enigma' 
                WHEN json_extract_string(row_to_json(t), '$.url') ILIKE '%/biergarten-tropera-frutillar%' THEN 'Biergarten Tropera Frutillar' 
                WHEN json_extract_string(row_to_json(t), '$.url') ILIKE '%/barros-negros%' THEN 'Barros Negros' 
                WHEN length(trim(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))) > 0 THEN
                    trim(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '^(Disfruta de tu beneficio en|\d+ De Dcto En Restaurantes (Mallplaza|Vivo Imperio)|Martes De Borderio|Borderio|Sog)\s*', '', 'i'))
                WHEN length(trim(json_extract_string(row_to_json(t), '$.title'))) < 3 THEN
                    replace(regexp_extract(json_extract_string(row_to_json(t), '$.url'), '/detalle/([^/?]+)', 1), '-', ' ')
                ELSE json_extract_string(row_to_json(t), '$.title') 
            END as title, CAST(json_extract_string(row_to_json(t), '$.category') AS VARCHAR) as category 
        FROM read_json_auto('{{JSON_BASE_PATH}}/falabella.json', columns={'title': 'VARCHAR', 'url': 'VARCHAR', 'category': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Especial Verano%' 
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Especial Invierno%' 
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Experiencia Verano%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Novedades%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%BlackOut%'
        UNION
        -- Ripley (Do not trust bank category)
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category FROM read_json_auto('{{JSON_BASE_PATH}}/ripley.json', columns={'title': 'VARCHAR'}) t
        UNION
        -- BancoEstado (Do not trust bank category - tags local restaurants as Antojo)
        SELECT
            CASE
                WHEN lower(trim(json_extract_string(row_to_json(t), '$.title'))) = 'dynos restaurant bar' THEN 'Dynos'
                ELSE json_extract_string(row_to_json(t), '$.title')
            END as title,
            NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/bancoestado.json', columns={'title': 'VARCHAR'}) t
        UNION
        -- Cencosud
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category FROM read_json_auto('{{JSON_BASE_PATH}}/cencosud.json', columns={'title': 'VARCHAR'}) t
        UNION
        -- BICE: extraer nombre de la línea 3 de description (formato antiguo), o usar 'title' (formato actual). Normalización.
        SELECT 
           CASE 
               WHEN COALESCE(NULLIF(regexp_extract(json_extract_string(row_to_json(t), '$.description'), '\n[^\n]+\n([^\n]+)\n', 1), ''), json_extract_string(row_to_json(t), '$.title')) ILIKE '%HELADOS EL TALLER CHILE%' THEN 'El Taller'
               ELSE COALESCE(NULLIF(regexp_extract(json_extract_string(row_to_json(t), '$.description'), '\n[^\n]+\n([^\n]+)\n', 1), ''), json_extract_string(row_to_json(t), '$.title'))
           END as title, CAST(json_extract_string(row_to_json(t), '$.category') AS VARCHAR) as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/bice.json', columns={'title': 'VARCHAR', 'description': 'VARCHAR', 'category': 'VARCHAR'}) t
        WHERE lower(json_extract_string(row_to_json(t), '$.title')) != 'visa'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Dólares BICE%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Selección del Chef%'
          AND COALESCE(NULLIF(regexp_extract(json_extract_string(row_to_json(t), '$.description'), '\n[^\n]+\n([^\n]+)\n', 1), ''), json_extract_string(row_to_json(t), '$.title')) IS NOT NULL
          AND COALESCE(NULLIF(regexp_extract(json_extract_string(row_to_json(t), '$.description'), '\n[^\n]+\n([^\n]+)\n', 1), ''), json_extract_string(row_to_json(t), '$.title')) != ''
        UNION
        -- Itau (Use json parsing to avoid schema errors if category is missing in old scrapes)
        SELECT title, TRY_CAST(json_extract_string(row_to_json(t), '$.category') AS VARCHAR) as category 
        FROM read_json_auto('{{JSON_BASE_PATH}}/itau.json', columns={'title': 'VARCHAR', 'category': 'VARCHAR'}) t
        UNION
        -- Internacional
        -- Internacional: Limpiar sufijos de fecha/día para que el restaurant_id sea consistente
        SELECT 
            CASE 
                WHEN json_extract_string(row_to_json(t), '$.title') ILIKE '%Enebro%' THEN 'Enebro'
                ELSE regexp_replace(regexp_replace(json_extract_string(row_to_json(t), '$.title'), '(?i)^\s*s[aá]bados?\s+', ''), '(?i)\s+(lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bados?|domingo|enero|febrero|marzo|abril|mayo|junio|julio|agosto|sept|septiembre|octubre|noviembre|nov\.|diciembre|dic).*$', '')
            END as title, NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/internacional.json', columns={'title': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Sabados Domani%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Pesca de los Mekis%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%RESTOFANS%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%PedidosYa%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Penguin%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Perry Ellis%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Trial%'
        UNION
        -- Banco Security: Strip "- Banca Joven" and "- Justo" suffixes
        SELECT 
            regexp_replace(json_extract_string(row_to_json(t), '$.title'), '\s*-\s*(Banca Joven|Justo)\s*$', '', 'i') as title, NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/bancosecurity.json', columns={'title': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
          AND json_extract_string(row_to_json(t), '$.title') != ''
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%Rappi%'
          AND json_extract_string(row_to_json(t), '$.title') NOT ILIKE '%- Justo%'
        UNION
        -- Copec Pay
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/copec_pay.json', columns={'title': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
        UNION
        -- WOM
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/wom.json', columns={'title': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
        UNION
        -- Mach
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/mach.json', columns={'title': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
        UNION
        -- Lider BCI
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/liderbci.json', columns={'title': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
        UNION
        -- Coopeuch
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/coopeuch.json', columns={'title': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
        UNION
        -- Entel
        SELECT json_extract_string(row_to_json(t), '$.title') as title, NULL as category
        FROM read_json_auto('{{JSON_BASE_PATH}}/entel.json', columns={'title': 'VARCHAR'}) t
        WHERE json_extract_string(row_to_json(t), '$.title') IS NOT NULL
    ) all_sources
);

INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, is_chain, cuisine_type)
SELECT 
    restaurant_id,
    first(title) as name,
    normalized_name,
    first(category) as category,
    bool_or(is_chain) as is_chain,
    -- Clasificación de Cuisine Type para Antojos
    CASE 
        WHEN first(category) != 'Antojo' THEN NULL
        WHEN regexp_matches(upper(strip_accents(first(title))), '(MCDONALD|BURGER KING|WENDY|BURGERBEEF|CARL.?S JR|JUST BURGER|WENDYS)') THEN 'Burger'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(PAPA JOHN|DOMINO''S|PIZZA HUT|MELT|LOVDO|LITTLE CAESAR|PIZZA PIZZA|SICILY PIZZERIA|HAPPY BOX|HAPPY BOX PIZZA)') THEN 'Pizza'
        -- Dominó (con tilde) -> Completos. Domino (sin nada o con 's) -> Pizza
        WHEN first(title) ILIKE '%Dominó%' THEN 'Completos'
        WHEN first(title) ILIKE '%Domino%' THEN 'Pizza' -- Fallback 
        WHEN regexp_matches(upper(strip_accents(first(title))), '(JUAN MAESTRO|SUBWAY|FUENTE SUIZA|LA SANGUCHERA del BARRIO|DANES|PEDRO JUAN)') THEN 'Sandwich'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(DOGGIS)') THEN 'Completos'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(SUSHI BLUES|CRUNCHY ROLLS|SAKURA|NIKARA SUSHI|MR SUSHI|MINAMI SUSHI|SUSHI RYGE|TAKOI|KOBO)') THEN 'Sushi'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(KFC|POLLO STOP|BARRIO CHICKEN|BARRIO CHICK''EN|CHICKEN FACTORY|BLACK CHICKEN|TARRAGONA)') THEN 'Pollo'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(STARBUCKS|JUAN VALDE[ZS]|MARLEY COFFEE|BLACK\s*DROP|CAFE FIKA|PHILIA)') THEN 'Cafe'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(DUNKIN)') THEN 'Donas'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(VELVET)') THEN 'Galleta'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(MR PRETZEL|MR\. PRETZELS)') THEN 'Pretzel'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(COPPELIA|SIENNA BAKERY|AMELIE|DULCERIA|DULCES ISSA|FRUTILLAR|PASTELERIA|BARQUILLERIA|FACTORY NINE|TERE YOUNG|BUFFALO WAFLES|BUFFALO WAFFLES)') THEN 'Pasteleria'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(LA FETE|LEONIDAS|BOZZO|LE VICE|CAKAO|VARSOVIENNE|CARAMEL)') THEN 'Chocolate'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(CASTANO)') THEN 'Panaderia'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(YOGEN FRUZ|SAVORY|HELADERIA LARRS|LARRS|EL TALLER|FUKU MOCHI|BIANCO\s*LATTE|BIANCOLATTE|POGA HELADERIA|OGGI GELATO|DILUSSO|PATAGONIA SCHOKOLAND|CIAO AMORE|DAI!|LA MELA)') THEN 'Helado'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(BOOST)') THEN 'Jugo'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(CHINA WOK|CHINA 365|CHINA365|TAKE A WOK|PF CHANG|P\.F\. CHANG|UDON)') THEN 'Asiática/China'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(TACO BELL|TOMMY BEANS|JALISCO|EKEKO)') THEN 'Mexicana'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(MAMUT|BUFFET EXPRESS|FORK|MUU GRILL|TANTA|BARRA CHALACA|KECHUA|SABOR Y AROMA)') THEN 'General/Grill'
        WHEN regexp_matches(upper(strip_accents(first(title))), '(PIWEN)') THEN 'Frutos Secos'
        ELSE NULL
    END as cuisine_type
FROM all_titles
GROUP BY restaurant_id, normalized_name
    ON CONFLICT (restaurant_id) DO UPDATE SET
        is_chain = EXCLUDED.is_chain,
        category = EXCLUDED.category,
        cuisine_type = EXCLUDED.cuisine_type;

-- Normalizar cualquier restaurante huérfano o legado que no sea una cadena masiva a 'Restaurante'
UPDATE dim_restaurants 
SET category = 'Restaurante'
WHERE category = 'Antojo'
  AND NOT regexp_matches(upper(strip_accents(name)), '(MCDONALD|BURGER KING|WENDY|CARL.?S JR|JUST BURGER|PAPA JOHN|DOMINO|PIZZA HUT|MELT|LOVDO|LITTLE CAESAR|PIZZA PIZZA|DOGGIS|JUAN MAESTRO|SUBWAY|PEDRO JUAN|TOMMY\s*BEANS|TOMMYBEANS|KFC|TARRAGONA|POLLO STOP|BARRIO CHICKEN|STARBUCKS|DUNKIN|JUAN VALDE[ZS]|MARLEY COFFEE|CASTANO|YOGEN FRUZ|SAVORY|COPPELIA|EMPORIO LA ROSA|BUFFALO WAFLES|BUFFALO WAFFLES|BOOST|MR\s*PRETZEL|MR\.\s*PRETZELS|BOZZO|LA FETE|LEONIDAS|VARSOVIENNE|MAMUT|CHINA\s*365|CHINA365|CHINA WOK|BUFFET EXPRESS|FORK)');




