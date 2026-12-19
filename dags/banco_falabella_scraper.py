import os
import sys
import re
import json
import time
import logging
import contextlib
import unicodedata
import urllib.parse
from datetime import datetime, timezone
from typing import List, Dict, Optional
from bs4 import BeautifulSoup

from playwright.sync_api import Page

_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
if _THIS_DIR not in sys.path:
    sys.path.insert(0, _THIS_DIR)

from portfolio.libs.browser_factory import open_stealth_browser, create_stealth_context

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def clean_inferred_name(raw_name: str) -> str:
    # 1. Decode percent encoding if present
    name = urllib.parse.unquote(raw_name)
    
    # 2. Fix known encoding issues (multi-char sequences before single-char)
    name = name.replace("â  Ã S", "s").replace("â  Ã N", "n").replace("ã N", "n").replace("ã©", "e").replace("ã", "a").replace("é", "e").replace("á", "a").replace("í", "i").replace("ó", "o").replace("ú", "u")
    
    # 2b. Map raw names first (to avoid stripping suffixes like "Ou Fratello" beforehand)
    name_clean = name.strip()
    name_lower = name_clean.lower().replace(" ", "").replace("-", "").replace("'", "")
    mappings = {
        "barrachalaca": "Barra Chalaca",
        "dosushi": "Do Sushi",
        "sushihome": "Sushi Home",
        "udon": "Udon",
        "udoan": "Udon",
        "elbodegon": "El Bodegon",
        "eljapones": "El Japones",
        "fuentesuiza": "Fuente Suiza",
        "lasantoria": "La Santoria",
        "barlasantoria": "La Santoria",
        "barlasantoriaoubarlasantoria": "La Santoria",
        "oubarlasantoria": "La Santoria",
        "fratelotratoria": "Fratello Trattoria",
        "fratellotrattoria": "Fratello Trattoria",
        "fratello": "Fratello Trattoria",
        "sietecortes": "Siete Cortes",
        "7cortes": "Siete Cortes",
        "takeawok": "Take a Wok",
        "mila": "Mila",
        "maestranza": "La Maestranza",
        "mesondelmarinero": "Meson del Marinero",
        "mesndelmarinero": "Meson del Marinero",
        "lebolrestobar": "Lebol Restobar",
        "lebol": "Lebol Restobar",
        "mamamia": "Mamma Mia",
        "churromania": "Churromania",
        "dulcentorno": "Dulcentorno",
        "emporiolarosa": "Emporio La Rosa",
        "palettas": "Palettas",
        "biancolatte": "Biancolatte",
        "boost": "Boost Juice",
        "mrpretzel": "Mr Pretzels",
        "dominos": "Dominos Pizza",
        "papajohns": "Papa Johns",
        "berlindonner": "Berlin Doner",
        "fridakalho": "Frida Kahlo",
        "dynus": "Dynos Chillan",
        "taurus": "Taurus Steak Bar Chillan",
        "jardin": "Jardin Mallinkrodt",
        "nomade": "Nomade Nikkei",
        "noviembre2ounomade": "Nomade Nikkei",
        "outerrangamos": "Terraangamos",
        "terralenga": "Terralenga Hualpen",
        "nuevassbeneficiosjunionkento": "Kento Gourmet",
        "beneficiosagostooufratello": "Fratello Trattoria"
    }
    
    if name_lower in mappings:
        return mappings[name_lower]
        
    # 2c. Ignore image dimensions, photo placeholders or banner artifacts
    if re.search(r'\d+x\d+', name) or re.search(r'(?i)\b(foto|banner|portada)\b', name):
        return "Unknown"
        
    # 3. Strip prefix garbage
    name = re.sub(
        r'(?i)^(Ajuste|Imagen|Febrero|Enero|Marzo|Abril|Mayo|Junio|Julio|Agosto|Septiembre|Octubre|Noviembre|Diciembre|Beneficios\s*\d*\s*Ou|Beneficios\s*Ou|Canje de)\s+',
        '',
        name
    )
    name = re.sub(r'(?i)^\d+(\s+Ou)?\s+', '', name)
    
    # 4. Strip suffix/middle garbage
    name = re.split(r'(?i)\s+Ou\s+', name)[0]
    name = re.sub(r'\s+\d+$', '', name)
    
    # 5. Fallback clean
    name_clean = name.strip()
    name_lower = name_clean.lower().replace(" ", "").replace("-", "").replace("'", "")
    if name_lower in mappings:
        return mappings[name_lower]
        
    if name_lower in ["beneficio", "beneficios", "descuento", "descuentos", "destacado", "destacados", "novedad", "novedades", "promocion", "promociones", "restaurante", "restaurantes", "antojo", "antojos"]:
        return "Unknown"

    return name_clean

def iso_to_spanish_date(iso_str: str) -> str:
    """Converts ISO timestamp (e.g. 2026-10-31T07:00:00.000Z) to Spanish date string."""
    if not iso_str:
        return ""
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        months = [
            "", "enero", "febrero", "marzo", "abril", "mayo", "junio",
            "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"
        ]
        return f"{dt.day} de {months[dt.month]} de {dt.year}"
    except Exception:
        return ""


class BancoScraper:
    """
    Scraper for Banco Falabella discounts using Playwright.
    Targets specific categories (Restaurantes, Antojos) and extracts deep details.
    Uses Click-and-Back SPA navigation for interactive cards.

    Version: 2.1.0 (Feb 2026)
    - Robustness: Added Smart Slug Generation (Priority candidates).
    - Robustness: Recursive Modal Fallback for hidden summaries.
    - Specific Fixes: Hardcoded Cabrera override & Dual Ampersand strategy.
    """
    
    # Active targets (only active category endpoints)
    TARGET_CATEGORIES = [
        {"url": "https://www.bancofalabella.cl/descuentos/restaurantes", "category": "Restaurante"},
        {"url": "https://www.bancofalabella.cl/descuentos/antojos", "category": "Antojo"}
    ]
    
    # Names to always check (even if not found in categories)
    EXTRA_NAMES = [
        "Vapiano",
        "Santa Brasa", 
        "Pistacho",
        "Pistacho Osorno",
        "Comedor Pelícano",
        "Muu Grill",
        "La Caperucita y el Lobo",
        "Tigre Bravo",
        "Tanta",
        "Badass Parque Arauco",
        "Da Salvatore Trattoria & Pizzeria",
        "La Fabrica"
    ]
    
    # Specific URLs provided by the user that might be missed by discovery
    MANUAL_URLS = [
        "https://www.bancofalabella.cl/descuentos/detalle/chilis",
        "https://www.bancofalabella.cl/descuentos/detalle/martes-de-borderio-krossbar",
        "https://www.bancofalabella.cl/descuentos/detalle/la-tabla-borderio",
        "https://www.bancofalabella.cl/descuentos/detalle/mccombodelmes",
        "https://www.bancofalabella.cl/descuentos/detalle/tommybeans",
        "https://www.bancofalabella.cl/descuentos/detalle/barrio-chicken",
        "https://www.bancofalabella.cl/descuentos/detalle/papa-johns",
        "https://www.bancofalabella.cl/descuentos/detalle/biancolatte",
        "https://www.bancofalabella.cl/descuentos/detalle/le-vice",
        "https://www.bancofalabella.cl/descuentos/detalle/mr-pretzel",
        "https://www.bancofalabella.cl/descuentos/detalle/dominos-pizza",
        "https://www.bancofalabella.cl/descuentos/detalle/dulceria-apoquindo",
        "https://www.bancofalabella.cl/descuentos/detalle/leonidas",
        "https://www.bancofalabella.cl/descuentos/detalle/volka",
        "https://www.bancofalabella.cl/descuentos/detalle/fidelio",
        "https://www.bancofalabella.cl/descuentos/detalle/esquina-tropera-coyhaique",
        "https://www.bancofalabella.cl/descuentos/detalle/enigma",
        "https://www.bancofalabella.cl/descuentos/detalle/biergarten-tropera-frutillar",
        "https://www.bancofalabella.cl/descuentos/detalle/restaurante-don-martin-chiloe",
        "https://www.bancofalabella.cl/descuentos/detalle/hijo-del-sol-santiago",
        "https://www.bancofalabella.cl/descuentos/detalle/dynos-chillan",
        "https://www.bancofalabella.cl/descuentos/detalle/boreal-bar-rancagua",
        "https://www.bancofalabella.cl/descuentos/detalle/barros-negros",
        "https://www.bancofalabella.cl/descuentos/detalle/ciros",
        "https://www.bancofalabella.cl/descuentos/detalle/sicily-pizzeria",
        "https://www.bancofalabella.cl/descuentos/detalle/baqueano-temuco",
        "https://www.bancofalabella.cl/descuentos/detalle/cattedrale-cucina-villarrica",
        "https://www.bancofalabella.cl/descuentos/detalle/cerveceria-kunstmann-valdivia",
        "https://www.bancofalabella.cl/descuentos/detalle/la-fabrica-talca",
        "https://www.bancofalabella.cl/descuentos/detalle/sog-la-piazza",
        "https://www.bancofalabella.cl/descuentos/detalle/mamma-gaucha-coyhaique",
        "https://www.bancofalabella.cl/descuentos/detalle/tropera-drugstore",
        "https://www.bancofalabella.cl/descuentos/detalle/terralomas-concepcion",
        "https://www.bancofalabella.cl/descuentos/detalle/borderio-kechua",
        "https://www.bancofalabella.cl/descuentos/detalle/martina-lounge-bar",
        "https://www.bancofalabella.cl/descuentos/detalle/nolia",
        "https://www.bancofalabella.cl/descuentos/detalle/sushi-y-burger-home",
        "https://www.bancofalabella.cl/descuentos/detalle/kila-coffee",
        "https://www.bancofalabella.cl/descuentos/detalle/sempre-pasta",
        "https://www.bancofalabella.cl/descuentos/detalle/petit",
        "https://www.bancofalabella.cl/descuentos/detalle/panchita",
        "https://www.bancofalabella.cl/descuentos/detalle/danas",
        "https://www.bancofalabella.cl/descuentos/detalle/kato",
        "https://www.bancofalabella.cl/descuentos/detalle/40-de-dcto-en-restaurantes-mallplaza-tanta",
        "https://www.bancofalabella.cl/descuentos/detalle/40-de-dcto-en-restaurantes-mallplaza-barra-chalaca",
        "https://www.bancofalabella.cl/descuentos/detalle/40-de-dcto-en-restaurantes-mallplaza-muu-grill",
        "https://www.bancofalabella.cl/descuentos/detalle/40-de-dcto-en-restaurantes-mallplaza-ekeko",
        "https://www.bancofalabella.cl/descuentos/detalle/40-de-dcto-en-restaurantes-mallplaza-el-japones"
    ]

    EXCLUDED_NON_RESTAURANT_SLUGS = {
        'ktm', 'mumbai', 'thermomix', 'uno-salud-dental', 'clinica-belenus', 'sana-salud',
        'centro-de-salud-uss', 'carvuk', 'salud-y-bienestar', 'automotriz',
        'cuotas-sin-interes-en-viajes-falabella', 'canje-de-traslados-viajes-falabella',
        'canje-de-hoteles-viajes-falabella', 'autoplanet', 'jueves-de-belleza-mallplaza-clinica-cela',
        'copec', 'petrobras', 'shell', 'bencina'
    }

    def __init__(self):
        self.bank_name = "banco_falabella"
        self.missed_names = []
        self.rsc_urls = []
        self.category_cards = {}

    def _extract_benefit_cards_from_category(self, html: str, category: str) -> Dict[str, Dict]:
        """Extracts structured card dictionaries from the Next.js category payload."""
        cards = {}
        DAY_MAP = {
            "lunes": "LU", "martes": "MA", "miércoles": "MI", "miercoles": "MI",
            "jueves": "JU", "viernes": "VI", "sábado": "SA", "sabado": "SA", "domingo": "DO"
        }
        
        pattern = re.compile(
            r'\\?"benefitCard\\?":\s*\\?\{(.*?)\\?\},(.*?)\\?"benefitTitle\\?":\\?"([^\\"]+)\\?"',
            re.DOTALL
        )
        
        for m in pattern.finditer(html):
            inner = m.group(1)
            outer = m.group(2)
            benefit_title = m.group(3).strip()
            
            # linkUrl
            link_m = re.search(r'\\?"linkUrl\\?":\\?"(/descuentos/detalle/[^\\"]+)\\?"', inner)
            if not link_m:
                continue
            link_url = link_m.group(1)
            slug = link_url.split('/')[-1].lower()
            if slug in self.EXCLUDED_NON_RESTAURANT_SLUGS:
                continue
            full_url = "https://www.bancofalabella.cl" + link_url
            
            # discount_pct
            pct_m = re.search(r'\\?"centerDiscountText\\?":\\?"([^\\"]+)\\?"', inner)
            pct = pct_m.group(1).strip() if pct_m else ""
            
            # discount_type
            type_m = re.search(r'\\?"bottomDiscountText\\?":\\?"([^\\"]+)\\?"', inner)
            disc_type = type_m.group(1).strip() if type_m else ""
            
            # validity
            end_m = re.search(r'\\?"endDate\\?":\\?"([^\\"]+)\\?"', inner) or re.search(r'\\?"limitDate\\?":\\?"([^\\"]+)\\?"', inner)
            validity = iso_to_spanish_date(end_m.group(1)) if end_m else ""
            
            # discountDays
            days_m = re.search(r'\\?"discountDays\\?":\s*\[(.*?)\]', inner)
            active_days = []
            if days_m:
                raw_days = [d.strip().strip('\\"').strip('"').lower() for d in days_m.group(1).split(',') if d.strip()]
                active_days = [DAY_MAP.get(d, d.upper()) for d in raw_days]
                
            # creditCards from outer or inner
            cards_m = re.search(r'\\?"creditCards\\?":\s*\[(.*?)\]', outer) or re.search(r'\\?"creditCards\\?":\s*\[(.*?)\]', inner)
            card_types = []
            if cards_m:
                card_types = [c.strip().strip('\\"').strip('"') for c in cards_m.group(1).split(',') if c.strip()]
            if not card_types:
                card_types = ["CMR Mastercard", "CMR Mastercard Premium", "CMR Mastercard Elite", "Tarjeta Débito Banco Falabella"]
                
            # region
            region_m = re.search(r'\\?"region\\?":\s*\[(.*?)\]', outer) or re.search(r'\\?"region\\?":\s*\[(.*?)\]', inner)
            location = ""
            if region_m:
                regs = [r.strip().strip('\\"').strip('"') for r in region_m.group(1).split(',') if r.strip()]
                location = regs[0] if regs else ""
                
            # description (modality)
            desc_m = re.search(r'\\?"description\\?":\\?"([^\\"]+)\\?"', inner)
            modality = desc_m.group(1).strip() if desc_m else ""
            
            slug = link_url.split('/')[-1]
            cards[slug] = {
                "url": full_url,
                "extraction_timestamp": datetime.now(timezone.utc).isoformat(),
                "title": benefit_title,
                "discount_pct": pct,
                "discount_type": disc_type,
                "active_days": active_days,
                "validity": validity,
                "modality": modality,
                "location": location,
                "card_types": card_types,
                "discount_details": f"{pct} {disc_type}".strip(),
                "conditions": f"Modalidad: {modality}",
                "address": "",
                "steps": "",
                "raw_text": f"{benefit_title} {pct} {disc_type} {validity} {modality}",
                "category": category,
                "location_details": []
            }
            
        return cards

    def _find_rsc_url(self, name: str) -> Optional[str]:
        # 1. Clean the name to a base search term
        name_clean = re.sub(r'^(Dctos? (en|de) |Descuentos? (en|de)( restaurante[s]?)? |Experiencia |Beneficios? (del mes|agosto)?( de)? |Disfruta de tu beneficio en |\s*\d+%\s*(de\s*)?(dcto|descuento)\s+(en|de)\s+|Cuponeras?\s+)', '', name, flags=re.IGNORECASE).strip()
        name_slug = self._name_to_slug(name_clean)
        
        # 2. Try exact slug match
        for url in self.rsc_urls:
            url_slug = url.split("/detalle/")[-1].split("?")[0].lower()
            if url_slug == name_slug:
                return url
                
        # 3. Try partial matches (e.g. if name_slug is in url_slug or vice versa)
        name_words = set(name_slug.split('-'))
        for url in self.rsc_urls:
            url_slug = url.split("/detalle/")[-1].split("?")[0].lower()
            url_words = set(url_slug.split('-'))
            if name_words.issubset(url_words) or url_words.issubset(name_words):
                return url
                
        # 4. Try fuzzy overlap (if at least 2 words match)
        for url in self.rsc_urls:
            url_slug = url.split("/detalle/")[-1].split("?")[0].lower()
            url_words = set(url_slug.split('-'))
            intersection = name_words.intersection(url_words)
            important_intersection = {w for w in intersection if len(w) > 3}
            if len(important_intersection) >= 2:
                return url
                
        return None
    
    def _get_playwright_args(self) -> List[str]:
        return [
            "--no-sandbox",
            "--disable-setuid-sandbox",
            "--disable-dev-shm-usage",
            "--disable-accelerated-2d-canvas",
            "--disable-gpu"
        ]

    def _scroll_to_bottom(self, page: Page):
        """Scrolls the page to load all lazy-loaded items with more patience."""
        logger.info("Scrolling to load dynamic content (Relaxed pace)...")
        previous_height = page.evaluate("document.body.scrollHeight")
        for i in range(100): # Increased scroll attempts
            page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            time.sleep(3.5) # Increased wait for network/rendering
            new_height = page.evaluate("document.body.scrollHeight")
            if new_height == previous_height:
                # Double check: sometimes it takes a bit more for the loader to trigger
                time.sleep(2)
                if page.evaluate("document.body.scrollHeight") == new_height:
                    break
            previous_height = new_height
            if i % 10 == 0:
                logger.info(f"  Scroll iteration {i}...")

    def _extract_common_fields(self, page: Page, url: str) -> Dict:
        """Extract fields common to both Restaurante and Antojo."""
        data = {
            "url": url,
            "extraction_timestamp": datetime.now(timezone.utc).isoformat(),
            "title": "",
            "discount_pct": "",
            "discount_type": "",
            "active_days": [],
            "validity": "",
            "modality": "",
            "location": "",
            "card_types": [],
            "discount_details": "",
            "conditions": "",
            "address": "",
            "steps": "",
            "raw_text": ""
        }
        
        try:
            # --- TITLE ---
            try:
                title_el = page.locator("h1")
                if title_el.count() > 0:
                    raw_title = title_el.first.inner_text().strip()
                    # Check if title is generic
                    if raw_title.lower().startswith("disfruta de tu beneficio") or len(raw_title) < 3:
                        # Fallback 1: Breadcrumbs
                        try:
                            # Try to find the last breadcrumb item
                            breadcrumb = page.locator("[class*='Breadcrumb_wrapper-item']").last
                            if breadcrumb.count() > 0:
                                raw_title = breadcrumb.inner_text().strip()
                        except Exception:
                            pass
                            
                        # Fallback 2: URL Slug if it's still generic
                        if raw_title.lower().startswith("disfruta de tu beneficio") or len(raw_title) < 3:
                            slug = url.split("/detalle/")[-1].split("?")[0]
                            raw_title = slug.replace("-", " ").title()
                    
                    data["title"] = raw_title
            except Exception:
                pass
            
            # --- DISCOUNT PERCENTAGE ---
            try:
                pct_el = page.locator("text=/\\d+%/").first
                if pct_el.count() > 0:
                    data["discount_pct"] = pct_el.inner_text().strip()
            except Exception:
                pass
            
            # --- DISCOUNT TYPE ---
            try:
                type_el = page.locator("[class*='CardImage_text-bottom'], [class*='text-red']").first
                if type_el.count() > 0:
                    data["discount_type"] = type_el.inner_text().strip()
            except Exception:
                pass
                
            # --- ACTIVE DAYS ---
            try:
                days_locator = page.locator("[class*='DiscountDays_wrapper-day'][class*='isActive']")
                if days_locator.count() > 0:
                    for wrapper in days_locator.all():
                        day_text = wrapper.inner_text().strip()
                        if day_text:
                            data["active_days"].append(day_text)
            except Exception:
                pass
            
            # --- VALIDITY ---
            try:
                val_el = page.locator("text=/Válido hasta/").first
                if val_el.count() > 0:
                    validity_text = val_el.inner_text()
                    data["validity"] = validity_text.replace("Válido hasta", "").strip()
            except Exception:
                pass
            
            # --- MODALITY ---
            try:
                modality_img = page.locator("img[alt*='modalidad']").first
                if modality_img.count() > 0:
                    alt_val = modality_img.get_attribute("alt")
                    if alt_val:
                        data["modality"] = alt_val.replace("modalidad", "").strip()
            except Exception:
                pass
            
            # --- LOCATION ---
            try:
                loc_el = page.locator("[class*='mode-tag--region'] span").first
                if loc_el.count() > 0:
                    data["location"] = loc_el.inner_text().strip()
            except Exception:
                pass
            
            # --- CARD TYPES ---
            try:
                card_wrapper = page.locator("[class*='CardInfo_wrapper-card-images'] img, [class*='CardInfo_wrapper-images'] img, [class*='CardInfo_image-container'] img")
                if card_wrapper.count() > 0:
                    for img in card_wrapper.all():
                        alt = img.get_attribute("alt")
                        if alt:
                            data["card_types"].append(alt.strip())
            except Exception:
                pass
            
            # --- DETAIL BANNER TEXT ---
            try:
                detail_banner = page.locator("[class*='DetailBanner_wrapper-content']")
                if detail_banner.count() > 0:
                    data["steps"] = detail_banner.first.inner_text()
                    
                    paragraphs = page.locator("[class*='DetailBanner_wrapper-content'] [class*='ParagraphMarkdown_container']").all()
                    for p in paragraphs:
                        p_text = p.inner_text().strip()
                        if "%" in p_text and "dcto" in p_text.lower():
                            data["discount_details"] = p_text
                        elif "Condiciones:" in p_text:
                            data["conditions"] = p_text
                        elif "Dirección:" in p_text or "*Dirección" in p_text:
                            data["address"] = p_text.replace("*Dirección:", "").replace("Dirección:", "").strip()
            except Exception:
                pass

            # --- RAW TEXT (populated before discount_pct fallback so regex can inspect it) ---
            try:
                data["raw_text"] = page.inner_text("body")
            except Exception:
                pass

            # --- DISCOUNT PERCENTAGE FALLBACK ---
            # Si el selector del badge falla (ej. cambio de DOM / nodos separados),
            # rescatar el porcentaje desde discount_details, steps o el cuerpo principal de raw_text.
            if not data.get("discount_pct"):
                main_raw = (data.get("raw_text") or "").split("Conoce todos nuestros beneficios")[0]
                for candidate in (data.get("discount_details") or "", data.get("steps") or "", main_raw):
                    m_pct = re.search(r'(\d{1,2})\s*%', candidate)
                    if m_pct:
                        data["discount_pct"] = f"{m_pct.group(1)}%"
                        break
                
        except Exception as e:
            logger.warning(f"Error extracting common fields for {url}: {e}")
            data["error"] = str(e)
            
        return data

    def _extract_restaurante_locations(self, page: Page, data: Dict):
        """
        RESTAURANTE-ONLY: Deep location/address extraction.
        Handles 4 formats of location data from the detail banner.
        This logic is isolated so Antojo changes never affect it.
        """
        try:
            detail_banner = page.locator("[class*='DetailBanner_wrapper-content']")
            if detail_banner.count() == 0:
                return
            
            soup = BeautifulSoup(detail_banner.first.inner_html(), 'html.parser')
            uls = soup.find_all('ul', class_=lambda x: x and 'ListItemsMarkdown' in x)
            
            best_ul = None
            max_score = 0

            INSTRUCTION_KEYWORDS = [
                'menciona', 'dicta', 'indica', 'código', 'codigo', 'cupón', 'cupon',
                'rut', 'caja', 'pagar', 'pagando', 'solicita', 'reserva', 'paso',
                'sigue', 'usa ', 'listo!', 'disfruta', 'acumulable', 'promociones',
                'excluye', 'no aplica', 'exclusivo presencial', 'exclusivamente presencial',
                'solo presencial', 'válido para compras', 'valido para compras',
                'válido solo para', 'valido solo para', 'pide online', 'has tu reserva',
                'haz tu reserva', 'propina', 'souvenir', 'menú ejecutivo', 'menu ejecutivo',
                'boleta', 'factura', 'tope', 'cmr', 'débito', 'debito', 'tarjeta'
            ]
            LOCATION_KEYWORDS = [
                'mall', 'av.', 'avenida', 'calle', 'piso', 'local', 'boulevard', 'plaza',
                'esquina', 'region', 'región', 'km', 'parque', 'paseo', 'dirección',
                'direccion', 'santiago', 'providencia', 'las condes', 'vitacura', 'ñuñoa',
                'nunoa', 'la reina', 'viña', 'vina', 'concepción', 'concepcion', 'temuco',
                'antofagasta', 'valdivia', 'osorno', 'rancagua', 'talca', 'reñaca',
                'open kennedy', 'costanera', 'alto las condes', 'vivo ', 'borderío',
                'borderio', 'mercado bulnes', 'isidora', 'portal la dehesa', 'chicureo',
                'buin', 'villarrica', 'coyhaique', 'talcahuano', 'maipú', 'maipu'
            ]
            DAY_KEYWORDS = [
                'lunes', 'martes', 'miércoles', 'miercoles', 'jueves',
                'viernes', 'sábado', 'sabado', 'domingo', 'todos los'
            ]
            NON_TIME_COLON_RE = re.compile(r'(?<!\d):|:(?!\d{2})')

            def _is_condition_or_instruction(text: str) -> bool:
                tl = text.lower().strip()
                if len(tl) > 120:
                    return True
                return any(k in tl for k in INSTRUCTION_KEYWORDS)

            for candidate_ul in uls:
                items_text = []
                for li in candidate_ul.find_all('li'):
                    p_tag = li.find('p')
                    text = p_tag.get_text(strip=True) if p_tag else li.get_text(strip=True)
                    if text:
                        items_text.append(text)

                if not items_text:
                    continue

                loc_score = 0
                instr_score = 0
                for item in items_text:
                    text_lower = item.lower()
                    if _is_condition_or_instruction(item):
                        instr_score += 2
                    elif any(k in text_lower for k in LOCATION_KEYWORDS):
                        loc_score += 2
                    elif NON_TIME_COLON_RE.search(item) and any(d in text_lower for d in DAY_KEYWORDS):
                        loc_score += 1

                score = loc_score - instr_score
                if score > max_score:
                    max_score = score
                    best_ul = candidate_ul

            ul = best_ul if max_score > 0 else None

            if ul:
                raw_items = [li.get_text(strip=True) for li in ul.find_all('li') if li.get_text(strip=True)]
                # Filter out condition/instruction bullets mixed into a valid location list
                raw_items = [item for item in raw_items if not _is_condition_or_instruction(item)]
                has_colon_format = any(NON_TIME_COLON_RE.search(item) for item in raw_items)

                loc_details = []
                if has_colon_format:
                    for text in raw_items:
                        parts = NON_TIME_COLON_RE.split(text, maxsplit=1)
                        if len(parts) == 2:
                            loc_part = parts[0].strip()
                            days_part = parts[1].strip()
                            if loc_part and not _is_condition_or_instruction(loc_part):
                                loc_details.append({"location": loc_part, "days": days_part})
                        else:
                            loc_details.append({"location": text.strip(), "days": None})
                else:
                    locations = []
                    shared_days = None
                    for text in raw_items:
                        if any(kw in text.lower() for kw in DAY_KEYWORDS) and not any(k in text.lower() for k in LOCATION_KEYWORDS):
                            shared_days = text.strip()
                        else:
                            locations.append(text.strip())
                    for loc_name in locations:
                        loc_details.append({"location": loc_name, "days": shared_days})

                if loc_details:
                    data["location_details"] = loc_details
                    logger.info(f"    Extracted {len(loc_details)} detailed locations")
            
            # Format 3: "*Dirección: addr1 y addr2"
            elif not data.get("location_details") and data.get("address"):
                addr = data["address"]
                if re.search(r'\by\b', addr) and re.search(r'\d', addr):
                    parts = re.split(r'\s+y\s+', addr)
                    if len(parts) >= 2:
                        data["location_details"] = [{"location": p.strip(), "days": None} for p in parts if p.strip()]
                        logger.info(f"    Extracted {len(data['location_details'])} locations from address text")
                        
            # Format 4: Regex fallback
            if not data.get("location_details") and not data.get("address"):
                full_text = f"{data.get('steps','')} {data.get('conditions','')} {data.get('raw_text','')[:1000]}"
                address_pattern = r'(?i)\b(Av\.?|Avenida|Calle|Paseo|Camino|Ruta|Pasaje|Boulevard|Autopista|Del)\s+[^#\n]{1,50}?\d{3,6}'
                matches = list(re.finditer(address_pattern, full_text))
                if matches:
                    found = [m.group(0).strip() for m in matches if not any(y in m.group(0) for y in ['2024','2025','2026'])]
                    if found:
                        if len(found) > 1:
                            data["location_details"] = [{"location": a, "days": None} for a in found]
                            logger.info(f"    Extracted {len(found)} locations via regex")
                        else:
                            data["address"] = found[0]
                            logger.info(f"    Extracted address via regex: {found[0]}")
        except Exception as e:
            logger.warning(f"Error extracting Restaurante locations: {e}")

    def _extract_detail_page(self, page: Page, url: str, category: str = "Restaurante") -> Dict:
        """
        Dispatches to the correct extraction path based on category.
        Common fields are always extracted. Location logic only runs for Restaurantes.
        """
        time.sleep(0.8)
        data = self._extract_common_fields(page, url)
        
        # Fallback: ensure raw_text is populated if _extract_common_fields missed it
        if not data.get("raw_text"):
            try:
                data["raw_text"] = page.inner_text("body")
            except Exception:
                pass

        if category == "Restaurante":
            self._extract_restaurante_locations(page, data)
        # Antojo: no location extraction needed (SQL forces location_id='all')
        
        return data



    def scrape(self) -> List[Dict]:
        """
        Refactored scraping logic:
        1. Visit Category List
        2. Scroll once
        3. Iterate through cards and extract
        """
        all_data = []
        seen_offers = set() # To avoid duplicates between categories
        self.all_discovered_names = set()

        with open_stealth_browser(
            headless=True,
            humanize=True,
            locale="es-CL",
            window=(1280, 800),
            chromium_args=self._get_playwright_args(),
        ) as (browser, engine), contextlib.ExitStack() as _ctx_stack:
            context = create_stealth_context(
                browser,
                engine,
                viewport={'width': 1280, 'height': 800},
            )

            def _close_latest_context():
                try:
                    if context is not None:
                        context.close()
                except Exception:
                    pass

            _ctx_stack.callback(_close_latest_context)
            page = context.new_page()
            
            for cat_info in self.TARGET_CATEGORIES:
                category_url = cat_info["url"]
                category_label = cat_info["category"]
                
                try:
                    logger.info(f"--- Processing Category: {category_label} ({category_url}) ---")
                    page.goto(category_url, timeout=60000, wait_until="domcontentloaded")
                    time.sleep(8) 
                    self._scroll_to_bottom(page)
                    
                    # 1. Parse structured benefit cards directly from the category HTML!
                    html = page.content()
                    cat_cards = self._extract_benefit_cards_from_category(html, category_label)
                    self.category_cards.update(cat_cards)
                    for c_slug, c_data in cat_cards.items():
                        self.all_discovered_names.add(c_data["title"])
                    logger.info(f"  Parsed {len(cat_cards)} structured benefit cards from category HTML")

                    # Extract detail URLs strictly belonging to this category's benefit cards
                    category_detail_urls = [
                        c_data["url"] for slug, c_data in cat_cards.items() 
                        if c_data.get("url") and slug.lower() not in self.EXCLUDED_NON_RESTAURANT_SLUGS
                    ]
                    
                    # Also collect any visible card links in the category DOM container (scoped strictly to cards)
                    try:
                        dom_card_links = page.evaluate("""
                            () => {
                                const links = [];
                                const cards = document.querySelectorAll("div[class*='BenefitsCard_card'], div[class*='CardImage_container'], div[class*='NewCardBenefits']");
                                cards.forEach(c => {
                                    const a = c.querySelector('a[href*="/descuentos/detalle/"]');
                                    if (a && a.href) links.push(a.href);
                                });
                                return links;
                            }
                        """)
                        for u in dom_card_links:
                            u_slug = u.split("/detalle/")[-1].split("?")[0].lower()
                            if u not in category_detail_urls and u_slug not in self.EXCLUDED_NON_RESTAURANT_SLUGS:
                                category_detail_urls.append(u)
                    except Exception:
                        pass

                    rsc_urls = category_detail_urls
                    self.rsc_urls.extend(rsc_urls)
                    logger.info(f"  Extracted {len(rsc_urls)} exact category card URLs")
                    
                    # 2. Collect all names/titles first to define the work queue
                    time.sleep(3)
                    potential_names = page.evaluate("""
                        () => {
                            const cards = document.querySelectorAll("div[class*='BenefitsCard_card'], div[class*='CardImage_container']");
                            return Array.from(cards).map(c => {
                                const h = c.querySelector('h1, h2, h3, h4');
                                if (h && !h.innerText.toLowerCase().startsWith('dcto en restaurante')) {
                                    const text = h.innerText.trim();
                                    const lower = text.toLowerCase();
                                    if (lower.includes('novedades') || lower.includes('blackout') || lower.includes('canje') || lower.includes('cmr puntos')) {
                                        return "Unknown";
                                    }
                                    return text;
                                }
                                const img = c.querySelector('img');
                                if (img) {
                                    const alt = img.getAttribute('alt') || '';
                                    const altLower = alt.toLowerCase();
                                    if (alt && !altLower.startsWith('dcto en') && !altLower.startsWith('descuento en') && !altLower.startsWith('logo-')) {
                                        return alt.trim();
                                    }
                                    // Fallback: extract from src/srcset filename
                                    const imgUrl = img.getAttribute('src') || img.getAttribute('srcset') || '';
                                    if (imgUrl) {
                                        const match = imgUrl.match(/\\/([^\\/]+?)\\.(webp|png|jpg|jpeg)/);
                                        if (match) {
                                            let fn = match[1];
                                            fn = fn.replace(/^(Cards_|Card_|Cards-)/gi, '');
                                            fn = fn.replace(/(_card|_cascade|_targeted|_image|__\\d+__)/gi, '');
                                            fn = fn.replace(/[_-]/g, ' ').trim();
                                            return fn.replace(/\\w\\S*/g, (txt) => txt.charAt(0).toUpperCase() + txt.substr(1).toLowerCase());
                                        }
                                    }
                                    if (alt) return alt.trim();
                                }
                                return "Unknown";
                            });
                        }
                    """)
                    
                    # Clean and dedup names — keep raw for modal matching
                    queue = []  # list of (cleaned_name, raw_name)
                    for raw_name in potential_names:
                        cleaned_raw_name = clean_inferred_name(raw_name)
                        if cleaned_raw_name == "Unknown":
                            continue
                        name = re.sub(r'^(Dctos? (en|de) |Descuentos? (en|de)( restaurante[s]?)? |Experiencia |Beneficios? (del mes|agosto)?( de)? |Disfruta de tu beneficio en |\s*\d+%\s*(de\s*)?(dcto|descuento)\s+(en|de)\s+|Cuponeras?\s+)', '', cleaned_raw_name, flags=re.IGNORECASE).strip()
                            
                        if name and name != "Unknown" and name not in seen_offers:
                            queue.append((name, raw_name))
                            self.all_discovered_names.add(name)
                    
                    limit_items = None
                    limit_str = os.getenv("LIMIT_ITEMS")
                    if limit_str and limit_str.strip():
                        try:
                            lim = int(limit_str)
                            if lim > 0:
                                limit_items = lim
                        except ValueError:
                            pass

                    if limit_items is not None:
                        queue = queue[:limit_items]

                    # Phase 0: Direct extraction for all discovered benefit URLs
                    direct_urls = list(dict.fromkeys(rsc_urls))
                    if limit_items is not None:
                        direct_urls = direct_urls[:limit_items]

                    logger.info(f"Phase 0: Directly processing {len(direct_urls)} URLs for {category_label}...")
                    for idx, url in enumerate(direct_urls):
                        slug_disp = url.split("/detalle/")[-1].split("?")[0]
                        if slug_disp.lower() in self.EXCLUDED_NON_RESTAURANT_SLUGS:
                            continue
                        if any(d.get("url") == url for d in all_data):
                            continue
                        
                        # Recycle context every 40 items, recycle page every 15 items to prevent crashes
                        if (idx + 1) % 40 == 0:
                            try:
                                page.close()
                                context.close()
                            except Exception:
                                pass
                            context = create_stealth_context(
                                browser,
                                engine,
                                viewport={'width': 1280, 'height': 800},
                            )
                            page = context.new_page()
                        elif (idx + 1) % 15 == 0:
                            try:
                                page.close()
                            except Exception:
                                pass
                            page = context.new_page()
                            
                        logger.info(f"  [{category_label}] Direct #{idx+1}/{len(direct_urls)}: {slug_disp}")
                        extracted = False
                        
                        for attempt in range(2):
                            try:
                                page.goto(url, timeout=12000, wait_until="domcontentloaded")
                                time.sleep(1.0)
                                if page.locator("[class*='DetailBanner_wrapper-content'], h1").count() > 0:
                                    item_data = self._extract_detail_page(page, url, category=category_label)
                                    if item_data and item_data.get("title"):
                                        item_data["category"] = category_label
                                        all_data.append(item_data)
                                        raw_title = item_data.get("title")
                                        seen_offers.add(raw_title)
                                        clean_t = re.sub(r'^(Descuentos? en restaurante[s]? |Descuentos? en |Beneficio en |Disfruta de tu beneficio en |\d+%\s*dcto\s*en\s*)', '', raw_title, flags=re.IGNORECASE).strip()
                                        seen_offers.add(clean_t)
                                        seen_offers.add(slug_disp)
                                        logger.info(f"    ✓ Extracted: {clean_t} ({item_data.get('discount_pct')})")
                                        extracted = True
                                        break
                            except Exception as e:
                                logger.warning(f"    ⚠️ Error on direct URL {slug_disp} (attempt {attempt+1}): {e}")
                                try:
                                    page.close()
                                except Exception:
                                    pass
                                try:
                                    page = context.new_page()
                                except Exception:
                                    try:
                                        context.close()
                                    except Exception:
                                        pass
                                    context = create_stealth_context(
                                        browser,
                                        engine,
                                        viewport={'width': 1280, 'height': 800},
                                    )
                                    page = context.new_page()
                                time.sleep(1.0)
                                
                        # Fallback to category card data if detail page navigation failed
                        if not extracted and slug_disp in self.category_cards:
                            fallback_item = dict(self.category_cards[slug_disp])
                            all_data.append(fallback_item)
                            seen_offers.add(fallback_item["title"])
                            seen_offers.add(slug_disp)
                            logger.info(f"    ✓ Extracted via Category Card Fallback: {fallback_item['title']} ({fallback_item.get('discount_pct')})")

                    logger.info(f"Queue for {category_label}: {len(queue)} items")
                    
                    for name, raw_name in list(queue):
                        if name in seen_offers: continue
                        
                        # Phase 1: Robust Candidate Search
                        slug_candidates = self._get_slug_candidates(name)
                        
                        # Try exact RSC URL first if found
                        urls_to_try = []
                        exact_url = self._find_rsc_url(name)
                        if exact_url:
                            urls_to_try.append(exact_url)
                        for slug in slug_candidates:
                            if slug.lower() in self.EXCLUDED_NON_RESTAURANT_SLUGS:
                                continue
                            urls_to_try.append(f"https://www.bancofalabella.cl/descuentos/detalle/{slug}")
                            
                        # Dedup URLs to try while preserving order (max 3 to avoid timeouts)
                        seen_urls = set()
                        final_urls = []
                        for u in urls_to_try:
                            if u not in seen_urls:
                                final_urls.append(u)
                                seen_urls.add(u)
                            if len(final_urls) >= 3:
                                break
                        
                        extracted = False
                        for url in final_urls:
                            slug_disp = url.split("/detalle/")[-1].split("?")[0]
                            try:
                                logger.info(f"  [{category_label}] Phase 1: Trial for {name} ({slug_disp[:30]}...)")
                                page.goto(url, timeout=5000, wait_until="domcontentloaded")
                                time.sleep(0.8)
                                try:
                                    page.locator("[class*='DetailBanner_wrapper-content']").first.wait_for(state="visible", timeout=2000)
                                except Exception:
                                    pass
                                
                                # STRICT validation: DetailBanner must exist
                                if page.locator("[class*='DetailBanner_wrapper-content']").count() > 0:
                                    item_data = self._extract_detail_page(page, url, category=category_label)
                                    if item_data:
                                        item_data["category"] = category_label
                                        all_data.append(item_data)
                                        seen_offers.add(name)
                                        logger.info(f"    ✓ Extracted via Candidate: {slug_disp}")
                                        extracted = True
                                        break
                            except Exception:
                                pass
                                
                        if extracted:
                            continue
                        
                        # Phase 2: If Phase 1 failed, we stay on the detail page or landing.
                        # We'll handle modal fallback in a separate pass or just go back now.
                        # Let's go back specifically for this one if we really want it.
                        logger.warning(f"    ? Direct URL failed for {name}. Will try Modal later.")

                    # Phase 3: Modal Fallback Pass (only for what's left)
                    remaining = [(n, r) for n, r in queue if n not in seen_offers]
                    if remaining:
                        logger.info(f"--- Modal Fallback Pass for {len(remaining)} items in {category_label} ---")
                        page.goto(category_url, timeout=60000, wait_until="domcontentloaded")
                        time.sleep(8)
                        self._scroll_to_bottom(page)
                        
                        for name, raw_name in remaining:
                            if name in seen_offers: continue
                            try:
                                logger.info(f"  [{category_label}] Phase 2: Modal for {name} (raw: {raw_name[:40]})...")
                                
                                # More robust matching: iterate through cards and check substring
                                # Since Falabella truncates text on cards (e.g. "..."), exact has_text fails
                                all_cards = page.locator("div[class*='CardImage_top-content'], div[class*='NewCardBenefits_top-content'], div[class*='CardImage_container']").all()
                                card_target = None
                                
                                # Build fuzzy search term: first 2 words of cleaned name
                                name_words = name.split()
                                fuzzy_term = " ".join(name_words[:2]).lower() if len(name_words) >= 2 else name.lower()
                                
                                for c in all_cards:
                                    try:
                                        c_text = c.inner_text().lower()
                                        if name.lower() in c_text or raw_name.lower() in c_text:
                                            card_target = c
                                            break
                                    except Exception:
                                        pass
                                
                                # Fuzzy fallback: try first 2 words if exact match failed
                                if not card_target and len(fuzzy_term) >= 4:
                                    for c in all_cards:
                                        try:
                                            c_text = c.inner_text().lower()
                                            if fuzzy_term in c_text:
                                                card_target = c
                                                logger.info(f"    🔍 Fuzzy match on '{fuzzy_term}'")
                                                break
                                        except Exception:
                                            pass
                                
                                if card_target:
                                    card_target.scroll_into_view_if_needed(timeout=5000)
                                    time.sleep(1)
                                    try:
                                        if card_target.locator("h2, h3").count() > 0:
                                            card_target.locator("h2, h3").first.click(force=True)
                                        else:
                                            card_target.click(force=True)
                                    except Exception:
                                        # Fallback if standard click fails
                                        card_target.click(force=True)
                                    
                                    time.sleep(3.0)
                                    try:
                                        page.locator("[class*='DetailBanner_wrapper-content']").first.wait_for(state="visible", timeout=4000)
                                    except Exception:
                                        pass
                                    if page.locator("[class*='DetailBanner_wrapper-content']").count() > 0:
                                        item_data = self._extract_detail_page(page, page.url, category=category_label)
                                        if item_data:
                                            item_data["category"] = category_label
                                            all_data.append(item_data)
                                            seen_offers.add(name)
                                            logger.info(f"    ✓ Extracted via Modal")
                                        
                                        if "/detalle/" in page.url:
                                            page.go_back()
                                        else:
                                            page.keyboard.press("Escape")
                                        time.sleep(1.5)
                                    else:
                                        logger.error(f"    ❌ Modal failed to open for {name}")
                                        if "/detalle/" in page.url:
                                            page.go_back()
                                        else:
                                            page.keyboard.press("Escape")
                            except Exception as e:
                                logger.error(f"    ❌ Error in modal fallback for {name}: {e}")
                                try:
                                    if "/detalle/" in page.url:
                                        page.go_back()
                                    else:
                                        page.keyboard.press("Escape")
                                except Exception:
                                    pass
                                time.sleep(1.5)
                
                except Exception as e:
                    logger.error(f"Error processing category {category_url}: {e}")
                    try:
                        page.close()
                        context.close()
                    except Exception:
                        pass
                    context = create_stealth_context(
                        browser,
                        engine,
                        viewport={'width': 1280, 'height': 800},
                    )
                    page = context.new_page()
            
            # Phase 3: Check Extra Names (Force visit)
            logger.info("--- Checking Extra Names ---")
            for name in self.EXTRA_NAMES:
                if name in seen_offers: continue
                
                slug_candidates = self._get_slug_candidates(name)
                urls_to_try = []
                exact_url = self._find_rsc_url(name)
                if exact_url:
                    urls_to_try.append(exact_url)
                for slug in slug_candidates:
                    urls_to_try.append(f"https://www.bancofalabella.cl/descuentos/detalle/{slug}")
                
                seen_urls = set()
                final_urls = []
                for u in urls_to_try:
                    if u not in seen_urls:
                        final_urls.append(u)
                        seen_urls.add(u)
                        
                for url in final_urls:
                    slug_disp = url.split("/detalle/")[-1].split("?")[0]
                    try:
                        page.goto(url, timeout=20000, wait_until="domcontentloaded")
                        time.sleep(4)
                        # STRICT validation
                        if page.locator("[class*='DetailBanner_wrapper-content']").count() > 0:
                            item_data = self._extract_detail_page(page, page.url, category="Restaurante")
                            if item_data and (item_data.get("title") or item_data.get("discount_pct")):
                                item_data["category"] = "Restaurante"
                                all_data.append(item_data)
                                seen_offers.add(name)
                                logger.info(f"  ✓ Extracted Extra via Candidate: {name} ({slug_disp})")
                                break
                    except Exception:
                        pass
            
            # Phase 4: Handle Manual URLs
            logger.info("--- Processing Manual URLs ---")
            for url in self.MANUAL_URLS:
                if any(d.get("url") == url for d in all_data):
                    continue
                
                try:
                    logger.info(f"  [Manual] Processing: {url}")
                    page.goto(url, timeout=30000, wait_until="domcontentloaded")
                    time.sleep(3)
                    
                    if page.locator("[class*='DetailBanner_wrapper-content']").count() > 0:
                        # Infer category for manual URLs
                        slug = url.split("/detalle/")[-1].split("?")[0].lower()
                        
                        # Default to Restaurante; only mark known chains as Antojo
                        CHAIN_SLUGS = ['mccombodelmes', 'tommybeans', 'barrio-chicken', 'papa-johns', 'biancolatte', 'le-vice', 'mr-pretzel', 'dominos-pizza', 'dulceria-apoquindo', 'leonidas', 'volka']
                        category = "Antojo" if slug in CHAIN_SLUGS else "Restaurante"
                            
                        item_data = self._extract_detail_page(page, url, category=category)
                        if item_data:
                            item_data["category"] = category
                            all_data.append(item_data)
                            
                            # Add to seen_offers to avoid false-positive missed offers alert
                            raw_title = item_data.get("title") or item_data.get("name")
                            if raw_title:
                                extracted_name = re.sub(r'^(Descuentos? en restaurante[s]? |Descuentos? en restuarante[s]? |Descuentos? en |Experiencia |Beneficio |Disfruta de tu beneficio en |\d+% (de )?dcto en )', '', raw_title, flags=re.IGNORECASE).strip()
                                seen_offers.add(extracted_name)
                                
                                def clean_str(s):
                                    s = ''.join(c for c in unicodedata.normalize('NFD', s) if unicodedata.category(c) != 'Mn')
                                    return s.lower().strip()
                                
                                clean_ext = clean_str(extracted_name)
                                for disc_name in self.all_discovered_names:
                                    clean_disc = clean_str(disc_name)
                                    ext_words = [w for w in clean_ext.split() if len(w) > 3]
                                    disc_words = [w for w in clean_disc.split() if len(w) > 3]
                                    shares_word = any(w1 in w2 or w2 in w1 for w1 in ext_words for w2 in disc_words)
                                    
                                    if (clean_disc in clean_ext or 
                                        clean_ext in clean_disc or 
                                        shares_word):
                                        seen_offers.add(disc_name)
                                        
                            logger.info(f"    ✓ Extracted Manual: {url}")
                except Exception as e:
                    logger.error(f"    ❌ Error processing manual URL {url}: {e}")
                    try:
                        page.close()
                    except Exception:
                        pass
                    page = context.new_page()

            # Final Zero-Miss Card Sync: Ensure all parsed category cards are in all_data
            for slug, card in self.category_cards.items():
                if slug.lower() in self.EXCLUDED_NON_RESTAURANT_SLUGS:
                    continue
                if not any(d.get("url") == card["url"] for d in all_data):
                    all_data.append(dict(card))
                    seen_offers.add(card["title"])
                    seen_offers.add(slug)
                    logger.info(f"  ✓ Added fallback category card: {card['title']} ({slug})")

            # Deduplicate all_data by normalized URL (prefer entries with richer details)
            dedup_by_url = {}
            for item in all_data:
                norm_u = (item.get("url") or "").split("?")[0].rstrip("/").lower()
                if not norm_u:
                    continue
                prev = dedup_by_url.get(norm_u)
                if prev is None:
                    dedup_by_url[norm_u] = item
                else:
                    prev_score = int(bool(prev.get("discount_pct"))) + len(prev.get("location_details") or []) + int(bool(prev.get("steps")))
                    curr_score = int(bool(item.get("discount_pct"))) + len(item.get("location_details") or []) + int(bool(item.get("steps")))
                    if curr_score > prev_score:
                        dedup_by_url[norm_u] = item
            if len(dedup_by_url) < len(all_data):
                logger.info(f"Deduplicated {len(all_data) - len(dedup_by_url)} duplicate URL entries in Falabella output.")
                all_data = list(dedup_by_url.values())

            # Calculate missed offers (discovered but not extracted)
            def normalize_clean(s: str) -> str:
                if not s:
                    return ""
                s = unicodedata.normalize('NFD', s)
                s = ''.join(c for c in s if unicodedata.category(c) != 'Mn')
                return re.sub(r'[^a-z0-9]', '', s.lower())

            clean_seen = {normalize_clean(s) for s in seen_offers if s}
            clean_seen.discard("")
            
            missed_names = []
            for disc_name in self.all_discovered_names:
                c_disc = normalize_clean(disc_name)
                if not c_disc or len(c_disc) < 3:
                    continue
                if c_disc in ["beneficio", "beneficios", "beneficiosdelmes", "beneficiosagosto", "descuento", "descuentos", "restaurante", "restaurantes", "antojo", "antojos", "destacado", "destacados"]:
                    continue
                if re.match(r'^beneficios(enero|febrero|marzo|abril|mayo|junio|julio|agosto|septiembre|octubre|noviembre|diciembre|delmes)$', c_disc):
                    continue
                matched = any(c_disc == s or (len(c_disc) >= 4 and (c_disc in s or s in c_disc)) for s in clean_seen)
                if not matched:
                    missed_names.append(disc_name)
                    
            missed_names = sorted(list(set(missed_names)))
            self.missed_names = missed_names
            
            if missed_names:
                logger.warning("=========================================")
                logger.warning(f"❌ MISSED OFFERS IN FALABELLA ({len(missed_names)}):")
                for m in missed_names:
                    logger.warning(f"  - {m}")
                logger.warning("=========================================")
                
                # Write to json/falabella_missed.json
                missed_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "json", "falabella_missed.json")
                os.makedirs(os.path.dirname(missed_path), exist_ok=True)
                try:
                    with open(missed_path, "w", encoding="utf-8") as f:
                        json.dump(missed_names, f, ensure_ascii=False, indent=4)
                    logger.info(f"✅ Saved missed offers to {missed_path}")
                except Exception as e:
                    logger.error(f"❌ Failed to save missed offers file: {e}")

                # Send Telegram alert
                try:
                    from portfolio.libs.alerts import send_alert
                    summary_names = ", ".join(missed_names[:8])
                    if len(missed_names) > 8:
                        summary_names += f" y {len(missed_names) - 8} más"
                    send_alert(
                        message=f"⚠️ Falabella Scraper detectó {len(missed_names)} ofertas no extraídas: {summary_names}",
                        level="WARNING",
                        context={"bank": "falabella", "count": len(missed_names), "missed": missed_names[:25]}
                    )
                except Exception as alert_e:
                    logger.error(f"Failed to dispatch Telegram alert for missed offers: {alert_e}")
            else:
                # Clear the file if empty
                missed_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "json", "falabella_missed.json")
                if os.path.exists(missed_path):
                    try:
                        os.remove(missed_path)
                    except Exception:
                        pass
        
        return all_data

    def _name_to_slug(self, name: str) -> str:
        """Helper to convert names to URL slugs with minimal cleaning."""
        # 1. Replace & with 'y' before cleaning symbols
        name = name.replace('&', ' y ')
        
        # 2. Standard normalization
        name = unicodedata.normalize('NFD', name)
        name = ''.join(c for c in name if unicodedata.category(c) != 'Mn')
        name = name.lower()
        name = re.sub(r'[^a-z0-9]+', '-', name)
        return name.strip('-')

    def _get_slug_candidates(self, name: str) -> List[str]:
        """
        Generates a prioritization list of possible slugs for a restaurant.
        Tries longer/specific names first, then cuts back to generic names.
        """
        # A. Clean name from obvious noise first
        name_clean = re.sub(r'^(Descuentos? en restaurante[s]? |Descuentos? en |Experiencia |Beneficio |Disfruta de tu beneficio en |\s*\d+% dcto en )', '', name, flags=re.IGNORECASE).strip()
        
        # 1. Try RAW slug first (exactly as it appears on the card)
        raw_slug = self._name_to_slug(name_clean)
        candidates = [raw_slug]

        # 1b. Try variations of ampersands (Falabella sometimes removes & instead of using 'y')
        if '&' in name_clean:
            # self._name_to_slug handles '&' -> ' y '
            # Let's try one where we just remove it
            name_no_amp = name_clean.replace('&', ' ')
            candidates.append(self._name_to_slug(name_no_amp))

        # 1c. Force specific missing restaurants
        if "cabrera" in name_clean.lower():
            candidates.append("la-cabrera-al-paso")
        
        # 2. Try WITHOUT mall names (as a secondary option)
        mall_patterns = r'(?i)\s+(Parque Arauco|Costanera Center|Mall Plaza|Alto Las Condes|Open Kennedy|Vivo Imperio|Plaza Egaña|Plaza Vespucio|Plaza Oeste|Plaza Tobalaba|Plaza Los Dominicos|Plaza Norte|Mirador del Alto)$'
        no_mall_name = re.sub(mall_patterns, '', name_clean).strip()
        base_slug = self._name_to_slug(no_mall_name)
        
        if base_slug != raw_slug:
            candidates.append(base_slug)
        
        # 3. Known Falabella URL Patterns
        candidates.append(f"40-{base_slug}")
        candidates.append(f"sog-{base_slug}")
        candidates.append(f"40-de-dcto-en-restaurantes-mallplaza-{base_slug}")
        candidates.append(f"40-de-dcto-en-restaurantes-vivo-imperio-{base_slug}")
        candidates.append(f"borderio-{base_slug}")
        
        # 4. Smart Regional Suffixes (Only append if city name is in restaurant name)
        regional_cities = ["talca", "concepcion", "antofagasta", "iquique", "arica", "la-serena", "serena", "vina", "vina-del-mar", "temuco", "valdivia", "puerto-varas", "osorno", "valp", "valparaiso"]
        for city in regional_cities:
            if city in name_clean.lower() or city.replace("-", " ") in name_clean.lower():
                candidates.append(f"{base_slug}-{city}")

        # 5. Recursive reduction (removing last words)
        words = base_slug.split('-')
        while len(words) > 1:
            words.pop()
            shorter = "-".join(words)
            if shorter:
                candidates.append(shorter)
        
        # Remove duplicates while preserving order
        seen = set()
        unique_candidates = []
        for c in candidates:
            if c not in seen:
                unique_candidates.append(c)
                seen.add(c)
                
        return unique_candidates




def main():
    logger.info("Starting Banco Falabella Daily Scraper (SPA Click Mode - Robust Version)")
    scraper = BancoScraper()
    data = scraper.scrape()
    
    if data:
        # Calculate Unique Stats
        unique_restaurants = {d.get("title") for d in data if d.get("category") == "Restaurante"}
        unique_antojos = {d.get("title") for d in data if d.get("category") == "Antojo"}
        
        logger.info("--- SCRAPING SUMMARY ---")
        logger.info(f"Total entries scraped: {len(data)}")
        logger.info(f"Unique Restaurants: {len(unique_restaurants)}")
        logger.info(f"Unique Antojos: {len(unique_antojos)}")
        logger.info("------------------------")

        out_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "json", "falabella.json")
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=4)
        logger.info(f"✅ Scraped {len(data)} items -> {out_path}")
    else:
        logger.warning("No data scraped.")

if __name__ == "__main__":
    main()

