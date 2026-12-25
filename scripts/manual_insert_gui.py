import os
import sys
import json
import hashlib
import datetime
import subprocess
import re
import threading
from urllib.parse import parse_qs, quote, urlparse
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn
import duckdb

OVERRIDES_LOCK = threading.Lock()

# Set terminal stdout to UTF-8
sys.stdout.reconfigure(encoding='utf-8')

PORT = 8050
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(BASE_DIR)
OVERRIDES_PATH = os.path.join(PROJECT_ROOT, 'dags', 'sql', 'transformers', 'zz_02_overrides.sql')
RUN_V2_PATH = os.path.join(BASE_DIR, 'run_v2.py')
DB_PATH = os.path.join(PROJECT_ROOT, 'dags', 'datitos_nam.duckdb')

BANKS = [
    {"id": "bci", "name": "BCI"},
    {"id": "falabella", "name": "Banco Falabella"},
    {"id": "bancochile", "name": "Banco de Chile"},
    {"id": "santander", "name": "Santander"},
    {"id": "ripley", "name": "Banco Ripley"},
    {"id": "cencosud", "name": "Cencosud"},
    {"id": "scotiabank", "name": "Scotiabank"},
    {"id": "bancoestado", "name": "Banco Estado"},
    {"id": "bice", "name": "Banco BICE"},
    {"id": "itau", "name": "Banco Itaú"},
    {"id": "internacional", "name": "Banco Internacional"},
    {"id": "bancosecurity", "name": "Banco Security"},
    {"id": "copec_pay", "name": "Copec Pay"},
    {"id": "liderbci", "name": "Líder BCI"},
    {"id": "coopeuch", "name": "Coopeuch"},
    {"id": "wom", "name": "WOM"},
    {"id": "mach", "name": "Mach"},
    {"id": "entel", "name": "Entel"},
    {"id": "rutpay", "name": "RutPay"}
]

DEFAULT_CARDS = {
    'bci': 'bci_credito_debito',
    'santander': 'santander_credito_debito',
    'bancochile': 'bancochile_general',
    'scotiabank': 'scotiabank_general',
    'falabella': 'falabella_general',
    'ripley': 'ripley_credito',
    'bancoestado': 'bancoestado_general',
    'cencosud': 'cencosud_scotiabank',
    'bice': 'bice_credito',
    'itau': 'itau_general',
    'internacional': 'internacional_credito',
    'bancosecurity': 'bancosecurity_credito',
    'copec_pay': 'copec_pay_general',
    'liderbci': 'liderbci_general',
    'coopeuch': 'coopeuch_general',
    'wom': 'wom_general',
    'mach': 'mach_credito',
    'entel': 'entel_general',
    'rutpay': 'rutpay_general'
}

CUISINE_TYPES = [
    "General", "Burger", "Pizza", "Sushi", "Pasteleria", "Chocolate",
    "Sandwich", "Pollo", "Cafe", "Heladeria", "Mexicana", "Carnes",
    "Panaderia", "Donas", "Galleta", "Pretzel", "Jugo", "Completos"
]


def get_last_day_of_current_month():
    today = datetime.date.today()
    next_month = today.replace(day=28) + datetime.timedelta(days=4)
    last_day = next_month - datetime.timedelta(days=next_month.day)
    return last_day.strftime('%Y-%m-%d')

def sanitize_sql_string(val):
    if not val:
        return ""
    return val.replace("'", "''").strip()

def strip_accents(text):
    import unicodedata
    return "".join(c for c in unicodedata.normalize('NFD', text) if unicodedata.category(c) != 'Mn')

def normalize_name(name):
    clean = strip_accents(name).upper().strip()
    clean = "".join(c if c.isalnum() or c.isspace() else "" for c in clean)
    return clean.replace(" ", "")

def read_gui_overrides():
    if not os.path.exists(OVERRIDES_PATH):
        return {}
    
    with open(OVERRIDES_PATH, 'r', encoding='utf-8') as f:
        content = f.read()
        
    overrides = {}
    pattern = re.compile(r'--\s*\[GUI_START_([a-f0-9a-zA-Z_]+)\]\n--\s*META:\s*(.*?)\n.*?--\s*\[GUI_END_\1\]', re.DOTALL)
    matches = pattern.findall(content)
    for block_id, meta_str in matches:
        try:
            meta = json.loads(meta_str)
            overrides[meta["offer_id"]] = meta
        except Exception as e:
            print(f"Error parsing metadata for {block_id}: {e}")
    return overrides

def delete_manual_offer_sql(offer_id):
    if not os.path.exists(OVERRIDES_PATH):
        return False
    
    with open(OVERRIDES_PATH, 'r', encoding='utf-8') as f:
        content = f.read()
        
    pattern = re.compile(
        r'--\s*\[GUI_START_(?:update_|delete_)?'
        + re.escape(offer_id)
        + r'\].*?--\s*\[GUI_END_(?:update_|delete_)?'
        + re.escape(offer_id)
        + r'\]\n?',
        re.DOTALL,
    )
    if not pattern.search(content):
        return False
        
    new_content = pattern.sub('', content)
    with open(OVERRIDES_PATH, 'w', encoding='utf-8') as f:
        f.write(new_content)
    return True

class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True

class RequestHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed_path = urlparse(self.path)
        
        # 1. Reject GET on /delete (mutating action requires POST)
        if parsed_path.path == '/delete':
            self.send_response(405)
            self.send_header('Allow', 'POST')
            self.send_header('Content-type', 'text/plain; charset=utf-8')
            self.end_headers()
            self.wfile.write(b"Method Not Allowed: use POST /delete")
            return

        # 2. Get Offers (AJAX API)
        if parsed_path.path == '/get_offers':
            params = parse_qs(parsed_path.query)
            bank_id = params.get('bank_id', [''])[0]
            if not bank_id:
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"bank_id required")
                return
                
            gui_overrides = read_gui_overrides()
            con = None
            try:
                con = duckdb.connect(DB_PATH, read_only=True)
                query = """
                    SELECT f.offer_id, r.name, r.category, f.discount_pct, f.valid_days, 
                           f.expiration_date, r.cuisine_type,
                           f.d_lunes, f.d_martes, f.d_miercoles, f.d_jueves, f.d_viernes, f.d_sabado, f.d_domingo,
                           f.conditions
                    FROM fact_offers f
                    JOIN dim_restaurants r ON f.restaurant_id = r.restaurant_id
                    WHERE f.bank_id = ?
                    ORDER BY r.name
                """
                rows = con.execute(query, [bank_id]).fetchall()
            except Exception as db_err:
                print(f"[ERROR] Error al leer ofertas en /get_offers: {db_err}")
                rows = []
            finally:
                if con is not None:
                    con.close()

            offers = []
            db_offer_ids = set()
            for r in rows:
                offer_id = r[0]
                db_offer_ids.add(offer_id)

                status = "scraped"
                if offer_id in gui_overrides:
                    if gui_overrides[offer_id].get("type") == "update":
                        status = "modified"
                elif r[14] in ("Manual GUI Insert", "Manual Insert GUI"):
                    status = "manual"
                
                exp_date = r[5].strftime('%Y-%m-%d') if r[5] else None
                
                days = []
                if r[7]: days.append("lunes")
                if r[8]: days.append("martes")
                if r[9]: days.append("miercoles")
                if r[10]: days.append("jueves")
                if r[11]: days.append("viernes")
                if r[12]: days.append("sabado")
                if r[13]: days.append("domingo")
                
                offers.append({
                    "offer_id": offer_id,
                    "name": r[1],
                    "category": r[2],
                    "discount_pct": r[3],
                    "valid_days": r[4],
                    "expiration_date": exp_date,
                    "cuisine_type": r[6],
                    "days": days,
                    "bank_id": bank_id,
                    "status": status
                })
                
            # Add deleted overrides that are no longer in the DB
            for offer_id, meta in gui_overrides.items():
                if meta.get("bank_id") == bank_id and meta.get("type") == "delete" and offer_id not in db_offer_ids:
                    offers.append({
                        "offer_id": offer_id,
                        "name": meta.get("name"),
                        "category": meta.get("category", "Restaurante"),
                        "discount_pct": meta.get("discount_pct", 0),
                        "valid_days": "Eliminada",
                        "expiration_date": meta.get("expiration_date"),
                        "cuisine_type": meta.get("cuisine_type", "General"),
                        "days": meta.get("days", []),
                        "bank_id": bank_id,
                        "status": "deleted"
                    })
                    
            # Also add manual inserts
            for offer_id, meta in gui_overrides.items():
                if meta.get("bank_id") == bank_id and meta.get("type", "insert") == "insert" and offer_id not in db_offer_ids:
                    offers.append({
                        "offer_id": offer_id,
                        "name": meta.get("name"),
                        "category": meta.get("category", "Restaurante"),
                        "discount_pct": meta.get("discount_pct", 0),
                        "valid_days": "Pendiente de consolidar",
                        "expiration_date": meta.get("expiration_date"),
                        "cuisine_type": meta.get("cuisine_type", "General"),
                        "days": meta.get("days", []),
                        "bank_id": bank_id,
                        "status": "manual"
                    })
            
            # Group by restaurant name
            grouped_offers = {}
            for o in offers:
                name = o["name"]
                if name not in grouped_offers:
                    grouped_offers[name] = {
                        "name": name,
                        "cuisine_type": o["cuisine_type"] or "General",
                        "category": o["category"],
                        "offers": []
                    }
                grouped_offers[name]["offers"].append(o)
                
            sorted_restaurants = sorted(grouped_offers.values(), key=lambda x: x["name"])
                    
            self.send_response(200)
            self.send_header('Content-type', 'application/json; charset=utf-8')
            self.end_headers()
            self.wfile.write(json.dumps(sorted_restaurants, ensure_ascii=False).encode('utf-8'))
            return

        # 3. Get Uncategorized Restaurants (AJAX API)
        if parsed_path.path == '/get_uncategorized':
            params = parse_qs(parsed_path.query)
            filter_type = params.get('filter_type', ['antojos_no_cuisine'])[0]
            
            con = None
            try:
                con = duckdb.connect(DB_PATH, read_only=True)
                if filter_type == 'antojos_no_cuisine':
                    query = """
                        SELECT restaurant_id, name, category, cuisine_type 
                        FROM dim_restaurants 
                        WHERE category = 'Antojo' AND (cuisine_type IS NULL OR cuisine_type = '' OR cuisine_type = 'General')
                        ORDER BY name
                    """
                elif filter_type == 'restaurantes_no_cuisine':
                    query = """
                        SELECT restaurant_id, name, category, cuisine_type 
                        FROM dim_restaurants 
                        WHERE category = 'Restaurante' AND (cuisine_type IS NULL OR cuisine_type = '' OR cuisine_type = 'General')
                        ORDER BY name
                    """
                elif filter_type == 'category_otros':
                    query = """
                        SELECT restaurant_id, name, category, cuisine_type 
                        FROM dim_restaurants 
                        WHERE category = 'Otros'
                        ORDER BY name
                    """
                else:
                    query = """
                        SELECT restaurant_id, name, category, cuisine_type 
                        FROM dim_restaurants 
                        WHERE category IS NULL OR category = ''
                        ORDER BY name
                    """
                rows = con.execute(query).fetchall()
            except Exception as db_err:
                print(f"[ERROR] Error al consultar dim_restaurants en /get_uncategorized: {db_err}")
                rows = []
            finally:
                if con is not None:
                    con.close()

            
            result = []
            for r in rows:
                result.append({
                    "restaurant_id": r[0],
                    "name": r[1],
                    "category": r[2] or "Otros",
                    "cuisine_type": r[3] or "General"
                })
                
            self.send_response(200)
            self.send_header('Content-type', 'application/json; charset=utf-8')
            self.end_headers()
            self.wfile.write(json.dumps(result, ensure_ascii=False).encode('utf-8'))
            return
            
        # 4. Render Page
        if parsed_path.path == '/':
            self.send_response(200)
            self.send_header('Content-type', 'text/html; charset=utf-8')
            self.end_headers()
            
            default_exp = get_last_day_of_current_month()
            
            banks_options = ""
            for b in BANKS:
                banks_options += f'<option value="{b["id"]}">{b["name"]}</option>'
                
            cuisine_options = ""
            for c in CUISINE_TYPES:
                cuisine_options += f'<option value="{c}">{c}</option>'
                
            html = f"""<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Overrides & Descuentos - BotGuaton</title>
    <link href="https://fonts.googleapis.com/css2?family=Outfit:wght@300;400;600;700&display=swap" rel="stylesheet">
    <style>
        :root {{
            --bg-color: #0f0c1b;
            --card-bg: rgba(255, 255, 255, 0.04);
            --border-color: rgba(255, 255, 255, 0.08);
            --text-color: #f3f4f6;
            --text-muted: #9ca3af;
            --accent-purple: #8b5cf6;
            --accent-pink: #ec4899;
            --success-color: #10b981;
            --error-color: #ef4444;
        }}

        * {{
            box-sizing: border-box;
            margin: 0;
            padding: 0;
            font-family: 'Outfit', sans-serif;
        }}

        body {{
            background: radial-gradient(circle at 50% 50%, #17153a 0%, #06030d 100%);
            color: var(--text-color);
            min-height: 100vh;
            padding: 2rem;
        }}

        .main-wrapper {{
            display: grid;
            grid-template-columns: 1fr;
            gap: 2rem;
            max-width: 1500px;
            margin: 0 auto;
        }}

        @media(min-width: 1024px) {{
            .main-wrapper {{
                grid-template-columns: 420px 1fr;
            }}
        }}

        .panel {{
            background: var(--card-bg);
            backdrop-filter: blur(20px);
            -webkit-backdrop-filter: blur(20px);
            border: 1px solid var(--border-color);
            border-radius: 24px;
            padding: 2rem;
            box-shadow: 0 10px 30px rgba(0, 0, 0, 0.4);
            height: fit-content;
        }}

        h1 {{
            font-size: 1.8rem;
            font-weight: 700;
            margin-bottom: 0.5rem;
            background: linear-gradient(135deg, #c084fc 0%, #f472b6 100%);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
        }}

        .subtitle {{
            color: var(--text-muted);
            font-size: 0.9rem;
            margin-bottom: 1.5rem;
        }}

        .form-group {{
            margin-bottom: 1.2rem;
        }}

        label {{
            display: block;
            font-size: 0.85rem;
            font-weight: 600;
            margin-bottom: 0.4rem;
            color: #d1d5db;
        }}

        input[type="text"],
        input[type="number"],
        input[type="date"],
        select {{
            width: 100%;
            padding: 0.7rem 0.9rem;
            background: rgba(0, 0, 0, 0.4);
            border: 1px solid var(--border-color);
            border-radius: 12px;
            color: white;
            font-size: 0.95rem;
            transition: all 0.3s ease;
            outline: none;
        }}

        input[type="text"]:focus,
        input[type="number"]:focus,
        input[type="date"]:focus,
        select:focus {{
            border-color: var(--accent-purple);
            box-shadow: 0 0 0 3px rgba(139, 92, 246, 0.3);
        }}

        .radio-group {{
            display: flex;
            gap: 1.5rem;
            margin-top: 0.2rem;
        }}

        .radio-label {{
            display: flex;
            align-items: center;
            gap: 0.5rem;
            cursor: pointer;
            font-weight: 400;
            font-size: 0.9rem;
        }}

        .radio-label input {{
            accent-color: var(--accent-purple);
            width: 1.1rem;
            height: 1.1rem;
        }}

        .checkbox-grid {{
            display: grid;
            grid-template-columns: repeat(3, 1fr);
            gap: 0.6rem;
            background: rgba(0, 0, 0, 0.3);
            padding: 0.8rem;
            border-radius: 12px;
            border: 1px solid var(--border-color);
        }}

        .checkbox-label {{
            display: flex;
            align-items: center;
            gap: 0.4rem;
            cursor: pointer;
            font-size: 0.85rem;
        }}

        .checkbox-label input {{
            accent-color: var(--accent-purple);
            width: 0.95rem;
            height: 0.95rem;
        }}

        .days-actions {{
            display: flex;
            gap: 0.5rem;
            margin-top: 0.4rem;
        }}

        .btn-mini {{
            background: rgba(255, 255, 255, 0.08);
            border: none;
            color: var(--text-color);
            padding: 0.2rem 0.6rem;
            border-radius: 6px;
            font-size: 0.75rem;
            cursor: pointer;
            transition: background 0.2s;
        }}

        .btn-mini:hover {{
            background: rgba(255, 255, 255, 0.15);
        }}

        .btn-submit {{
            width: 100%;
            padding: 0.85rem;
            background: linear-gradient(135deg, var(--accent-purple) 0%, var(--accent-pink) 100%);
            border: none;
            border-radius: 12px;
            color: white;
            font-size: 1rem;
            font-weight: 600;
            cursor: pointer;
            transition: transform 0.2s, box-shadow 0.2s;
            margin-top: 0.8rem;
            box-shadow: 0 4px 15px rgba(139, 92, 246, 0.3);
        }}

        .btn-submit:hover {{
            transform: translateY(-2px);
            box-shadow: 0 6px 20px rgba(139, 92, 246, 0.5);
        }}

        .btn-cancel {{
            width: 100%;
            padding: 0.85rem;
            background: rgba(239, 68, 68, 0.15);
            border: 1px solid var(--error-color);
            border-radius: 12px;
            color: #f87171;
            font-size: 1rem;
            font-weight: 600;
            cursor: pointer;
            transition: background 0.2s;
            margin-top: 0.5rem;
            display: none;
        }}

        .btn-cancel:hover {{
            background: rgba(239, 68, 68, 0.25);
        }}

        /* Table & Filters Styling */
        .filter-section {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
            gap: 1rem;
            margin-bottom: 1.5rem;
            background: rgba(255, 255, 255, 0.02);
            padding: 1rem;
            border-radius: 16px;
            border: 1px solid rgba(255, 255, 255, 0.05);
        }}

        .filter-item {{
            display: flex;
            flex-direction: column;
            gap: 0.3rem;
        }}

        .filter-item label {{
            font-size: 0.8rem;
            color: var(--text-muted);
            font-weight: normal;
        }}

        .table-container {{
            width: 100%;
            overflow-x: auto;
            max-height: 600px;
            overflow-y: auto;
        }}

        table {{
            width: 100%;
            border-collapse: collapse;
            text-align: left;
            font-size: 0.9rem;
        }}

        th, td {{
            padding: 0.9rem 1rem;
            border-bottom: 1px solid rgba(255, 255, 255, 0.05);
        }}

        th {{
            color: var(--text-muted);
            font-weight: 600;
            text-transform: uppercase;
            font-size: 0.75rem;
            letter-spacing: 0.05em;
            position: sticky;
            top: 0;
            background: #110e25;
            z-index: 10;
        }}

        tr.row-deleted td {{
            text-decoration: line-through;
            opacity: 0.4;
        }}

        tr:hover td {{
            background: rgba(255, 255, 255, 0.02);
        }}

        .font-bold {{
            font-weight: 600;
        }}

        .badge {{
            display: inline-block;
            padding: 0.2rem 0.5rem;
            border-radius: 6px;
            font-size: 0.75rem;
            font-weight: 600;
            border: 1px solid;
        }}

        .badge-restaurante {{
            background: rgba(139, 92, 246, 0.15);
            color: #c084fc;
            border-color: rgba(139, 92, 246, 0.3);
        }}

        .badge-antojo {{
            background: rgba(236, 72, 153, 0.15);
            color: #f472b6;
            border-color: rgba(236, 72, 153, 0.3);
        }}

        .badge-status {{
            font-size: 0.7rem;
            padding: 0.15rem 0.4rem;
            border-radius: 4px;
        }}

        .status-scraped {{
            background: rgba(255, 255, 255, 0.08);
            color: #d1d5db;
            border-color: rgba(255, 255, 255, 0.15);
        }}

        .status-modified {{
            background: rgba(234, 179, 8, 0.15);
            color: #fef08a;
            border-color: rgba(234, 179, 8, 0.4);
        }}

        .status-manual {{
            background: rgba(16, 185, 129, 0.15);
            color: #34d399;
            border-color: rgba(16, 185, 129, 0.4);
        }}

        .status-deleted {{
            background: rgba(239, 68, 68, 0.15);
            color: #f87171;
            border-color: rgba(239, 68, 68, 0.4);
        }}

        .actions {{
            display: flex;
            gap: 0.5rem;
        }}

        .btn-action {{
            padding: 0.25rem 0.5rem;
            border-radius: 6px;
            font-size: 0.8rem;
            font-weight: 600;
            text-decoration: none;
            cursor: pointer;
            border: none;
            transition: all 0.2s;
        }}

        .btn-edit {{
            background: rgba(16, 185, 129, 0.1);
            color: #34d399;
            border: 1px solid rgba(16, 185, 129, 0.3);
        }}

        .btn-edit:hover {{
            background: rgba(16, 185, 129, 0.2);
        }}

        .btn-delete {{
            background: rgba(239, 68, 68, 0.1);
            color: #f87171;
            border: 1px solid rgba(239, 68, 68, 0.3);
        }}

        .btn-delete:hover {{
            background: rgba(239, 68, 68, 0.2);
        }}

        .btn-restore {{
            background: rgba(234, 179, 8, 0.1);
            color: #fef08a;
            border: 1px solid rgba(234, 179, 8, 0.3);
        }}

        .btn-restore:hover {{
            background: rgba(234, 179, 8, 0.2);
        }}

        /* Alerts */
        .alert {{
            padding: 0.9rem 1.2rem;
            border-radius: 12px;
            margin-bottom: 1.5rem;
            font-weight: 500;
            font-size: 0.9rem;
            display: none;
        }}

        .alert-success {{
            background: rgba(16, 185, 129, 0.15);
            border: 1px solid var(--success-color);
            color: #34d399;
            display: block;
        }}
        
        .alert-error {{
            background: rgba(239, 68, 68, 0.15);
            border: 1px solid var(--error-color);
            color: #f87171;
            display: block;
        }}

        .edit-badge-indicator {{
            display: inline-block;
            background: #eab308;
            color: black;
            font-weight: bold;
            font-size: 0.7rem;
            padding: 0.1rem 0.4rem;
            border-radius: 4px;
            margin-left: 0.5rem;
            vertical-align: middle;
            display: none;
        }}

        .toggle-arrow {{
            display: inline-block;
            transition: transform 0.2s ease;
            margin-right: 0.5rem;
            color: var(--accent-purple);
        }}
        
        .restaurant-header-row:hover {{
            background: rgba(255, 255, 255, 0.04) !important;
        }}

        /* MODAL STYLING */
        .modal-overlay {{
            position: fixed;
            top: 0;
            left: 0;
            width: 100vw;
            height: 100vh;
            background: rgba(5, 3, 10, 0.85);
            backdrop-filter: blur(10px);
            -webkit-backdrop-filter: blur(10px);
            display: none;
            z-index: 1000;
            justify-content: center;
            align-items: center;
        }}

        .modal-box {{
            background: #110e25;
            border: 1px solid var(--border-color);
            border-radius: 28px;
            padding: 2.5rem;
            width: 90%;
            max-width: 900px;
            max-height: 85vh;
            display: flex;
            flex-direction: column;
            gap: 1.5rem;
            box-shadow: 0 20px 50px rgba(0, 0, 0, 0.6);
        }}

        .modal-header {{
            display: flex;
            justify-content: space-between;
            align-items: center;
        }}

        .modal-header h2 {{
            font-size: 1.6rem;
            font-weight: 700;
            background: linear-gradient(135deg, #c084fc 0%, #f472b6 100%);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
        }}

        .modal-close {{
            background: none;
            border: none;
            color: var(--text-muted);
            font-size: 2rem;
            cursor: pointer;
            transition: color 0.2s;
        }}

        .modal-close:hover {{
            color: white;
        }}

        .modal-filters {{
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 1rem;
            background: rgba(255, 255, 255, 0.02);
            padding: 1rem;
            border-radius: 16px;
            border: 1px solid rgba(255, 255, 255, 0.05);
        }}

        .modal-table-container {{
            flex: 1;
            overflow-y: auto;
            border: 1px solid var(--border-color);
            border-radius: 16px;
            background: rgba(0, 0, 0, 0.2);
        }}
    </style>
</head>
<body>
    <div class="main-wrapper">
        <!-- LEFT: Insert/Edit Form Panel -->
        <div class="panel">
            <h1>
                <span id="form-title">Agregar Oferta</span>
                <span id="edit-indicator" class="edit-badge-indicator">EDICIÓN</span>
            </h1>
            <p class="subtitle" id="form-subtitle">Crea una nueva oferta manual en overrides</p>
            
            <div id="status-alert" class="alert"></div>

            <form id="offer-form" action="/add" method="POST">
                <input type="hidden" id="edit_id" name="edit_id" value="">
                <input type="hidden" id="edit_source" name="edit_source" value="manual">

                <!-- Nombre del Local -->
                <div class="form-group">
                    <label for="name">Nombre del Local / Comercio</label>
                    <input type="text" id="name" name="name" required placeholder="Ej: Pizza Pizza, Mamut">
                </div>

                <!-- Categoría -->
                <div class="form-group">
                    <label>Categoría</label>
                    <div class="radio-group">
                        <label class="radio-label">
                            <input type="radio" id="cat-rest" name="category" value="Restaurante" checked onclick="toggleCuisine(true)">
                            Restaurante
                        </label>
                        <label class="radio-label">
                            <input type="radio" id="cat-anto" name="category" value="Antojo" onclick="toggleCuisine(false)">
                            Antojo
                        </label>
                    </div>
                </div>

                <!-- Cuisine Type -->
                <div class="form-group" id="cuisine-group">
                    <label for="cuisine_type">Especialidad / Tipo de Comida</label>
                    <select id="cuisine_type" name="cuisine_type">
                        {cuisine_options}
                    </select>
                </div>

                <!-- Banco -->
                <div class="form-group">
                    <label for="bank_id">Banco / Medio de Pago</label>
                    <select id="bank_id" name="bank_id" required>
                        {banks_options}
                    </select>
                </div>

                <!-- Porcentaje Descuento -->
                <div class="form-group">
                    <label for="discount_pct">Porcentaje de Descuento (%)</label>
                    <input type="number" id="discount_pct" name="discount_pct" min="1" max="100" required placeholder="Ej: 30 o 40">
                </div>

                <!-- Días de Vigencia -->
                <div class="form-group">
                    <label>Días de Vigencia</label>
                    <div class="checkbox-grid">
                        <label class="checkbox-label"><input type="checkbox" name="days" value="lunes"> Lunes</label>
                        <label class="checkbox-label"><input type="checkbox" name="days" value="martes"> Martes</label>
                        <label class="checkbox-label"><input type="checkbox" name="days" value="miercoles"> Miércoles</label>
                        <label class="checkbox-label"><input type="checkbox" name="days" value="jueves"> Jueves</label>
                        <label class="checkbox-label"><input type="checkbox" name="days" value="viernes"> Viernes</label>
                        <label class="checkbox-label"><input type="checkbox" name="days" value="sabado"> Sábado</label>
                        <label class="checkbox-label"><input type="checkbox" name="days" value="domingo"> Domingo</label>
                    </div>
                    <div class="days-actions">
                        <button type="button" class="btn-mini" onclick="selectDays(true)">Todos</button>
                        <button type="button" class="btn-mini" onclick="selectDays(false)">Limpiar</button>
                    </div>
                </div>

                <!-- Fecha de Expiración -->
                <div class="form-group">
                    <label for="expiration_date">Fecha de Expiración (Opcional)</label>
                    <input type="date" id="expiration_date" name="expiration_date" value="{default_exp}">
                </div>

                <!-- Re-consolidar DB -->
                <div class="form-group" style="display: flex; align-items: center; gap: 0.5rem; margin-top: 1rem;">
                    <input type="checkbox" id="run_pipeline" name="run_pipeline" checked style="width: 1.1rem; height: 1.1rem; accent-color: var(--accent-purple);">
                    <label for="run_pipeline" style="margin-bottom: 0; cursor: pointer; font-weight: normal; font-size: 0.85rem;">Consolidar base de datos al guardar</label>
                </div>

                <button type="submit" id="submit-btn" class="btn-submit">Guardar Oferta</button>
                <button type="button" id="cancel-btn" class="btn-cancel" onclick="cancelEdit()">Cancelar Edición</button>
            </form>
        </div>

        <!-- RIGHT: Table Panel with filter of Active Offers -->
        <div class="panel" style="flex: 1;">
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 0.5rem;">
                <h1>Buscador y Gestor de Ofertas</h1>
                <button class="btn-action" style="background: linear-gradient(135deg, var(--accent-purple) 0%, var(--accent-pink) 100%); color: white; padding: 0.6rem 1.2rem; border-radius: 12px; font-weight: 600; cursor: pointer; border: none; box-shadow: 0 4px 15px rgba(139, 92, 246, 0.2);" onclick="openUncategorizedModal()">
                    🏷️ Categorizar Locales
                </button>
            </div>
            <p class="subtitle">Filtra y gestiona cualquier oferta de los scrapers (vía overrides SQL)</p>
            
            <div class="filter-section">
                <!-- Banco -->
                <div class="filter-item">
                    <label for="filter_bank_id">Banco / Medio de Pago</label>
                    <select id="filter_bank_id" onchange="loadOffers(this.value)">
                        <option value="" disabled selected>-- Elige un Banco --</option>
                        {banks_options}
                    </select>
                </div>

                <!-- Buscar Nombre -->
                <div class="filter-item">
                    <label for="search_name">Buscar por Nombre</label>
                    <input type="text" id="search_name" placeholder="Buscar local..." oninput="filterAndRender()">
                </div>

                <!-- Filtrar Categoría -->
                <div class="filter-item">
                    <label for="filter_category">Categoría</label>
                    <select id="filter_category" onchange="filterAndRender()">
                        <option value="">Todas las categorías</option>
                        <option value="Restaurante">Restaurante</option>
                        <option value="Antojo">Antojo</option>
                    </select>
                </div>

                <!-- Filtrar Día -->
                <div class="filter-item">
                    <label for="filter_day">Día de Vigencia</label>
                    <select id="filter_day" onchange="filterAndRender()">
                        <option value="">Cualquier día</option>
                        <option value="lunes">Lunes</option>
                        <option value="martes">Martes</option>
                        <option value="miercoles">Miércoles</option>
                        <option value="jueves">Jueves</option>
                        <option value="viernes">Viernes</option>
                        <option value="sabado">Sábado</option>
                        <option value="domingo">Domingo</option>
                    </select>
                </div>

                <div id="loading-indicator" style="display: none; font-size: 0.85rem; color: var(--accent-purple); align-self: flex-end; margin-bottom: 0.5rem;">Cargando...</div>
            </div>

            <div class="table-container">
                <table>
                    <thead>
                        <tr>
                            <th>Nombre</th>
                            <th>Categoría</th>
                            <th colspan="3">Descuentos</th>
                            <th>Origen/Estado</th>
                            <th>Acciones</th>
                        </tr>
                    </thead>
                    <tbody id="offers-table-body">
                        <tr><td colspan="7" class="text-center" style="color: var(--text-muted); padding: 3rem; text-align: center;">Selecciona un banco en el filtro de arriba para visualizar las ofertas.</td></tr>
                    </tbody>
                </table>
            </div>
        </div>
    </div>

    <!-- UNCATEGORIZED RESTAURANTS MODAL -->
    <div id="uncategorized-modal" class="modal-overlay">
        <div class="modal-box">
            <div class="modal-header">
                <h2>Categorizar Locales Pendientes</h2>
                <button class="modal-close" onclick="closeUncategorizedModal()">&times;</button>
            </div>
            <p class="subtitle" style="margin-bottom: 0.5rem;">Asigna categorías o tipos de comida en overrides (UPDATE dim_restaurants)</p>
            
            <div class="modal-filters">
                <div class="filter-item">
                    <label for="modal-filter-type">Ver grupo de locales:</label>
                    <select id="modal-filter-type" onchange="loadUncategorized(this.value)">
                        <option value="antojos_no_cuisine">Antojos sin Tipo de Comida (Cuisine)</option>
                        <option value="restaurantes_no_cuisine">Restaurantes sin Tipo de Comida (Cuisine)</option>
                        <option value="category_otros">Locales con Categoría "Otros"</option>
                    </select>
                </div>
                <div class="filter-item">
                    <label for="modal-search">Buscar en este grupo:</label>
                    <input type="text" id="modal-search" placeholder="Escribe nombre a filtrar..." oninput="renderUncategorizedList()">
                </div>
            </div>

            <div class="modal-table-container">
                <table>
                    <thead>
                        <tr style="position: sticky; top: 0; background: #110e25; z-index: 10;">
                            <th>Nombre del Comercio</th>
                            <th>Categoría</th>
                            <th>Tipo de Comida</th>
                            <th>Acciones</th>
                        </tr>
                    </thead>
                    <tbody id="uncategorized-table-body">
                        <tr><td colspan="4" style="text-align: center; color: var(--text-muted); padding: 2rem;">Cargando locales...</td></tr>
                    </tbody>
                </table>
            </div>
        </div>
    </div>

    <script>
        function toggleCuisine(show) {{}}

        function selectDays(all) {{
            const checkboxes = document.querySelectorAll('input[name="days"]');
            checkboxes.forEach(cb => cb.checked = all);
        }}

        function toggleDetails(detailId, headerRow) {{
            const detailRow = document.getElementById(detailId);
            const arrow = headerRow.querySelector('.toggle-arrow');
            if (detailRow.style.display === 'none') {{
                detailRow.style.display = 'table-row';
                arrow.textContent = '▼';
                arrow.style.transform = 'rotate(90deg)';
                headerRow.style.background = 'rgba(255, 255, 255, 0.05)';
            }} else {{
                detailRow.style.display = 'none';
                arrow.textContent = '▶';
                arrow.style.transform = 'none';
                headerRow.style.background = 'none';
            }}
        }}

        let allBankData = [];

        function loadOffers(bankId) {{
            if (!bankId) return;
            const loader = document.getElementById('loading-indicator');
            loader.style.display = 'inline-block';
            
            fetch('/get_offers?bank_id=' + bankId)
                .then(response => response.json())
                .then(data => {{
                    loader.style.display = 'none';
                    allBankData = data;
                    filterAndRender();
                }})
                .catch(err => {{
                    loader.style.display = 'none';
                    document.getElementById('offers-table-body').innerHTML = '<tr><td colspan="7" class="text-center" style="color: var(--error-color); padding: 2rem; text-align: center;">Error al cargar ofertas.</td></tr>';
                    console.error(err);
                }});
        }}

        function filterAndRender() {{
            const bankId = document.getElementById('filter_bank_id').value;
            const searchText = document.getElementById('search_name').value.toLowerCase().trim();
            const filterCat = document.getElementById('filter_category').value;
            const filterDay = document.getElementById('filter_day').value;
            
            const tbody = document.getElementById('offers-table-body');
            tbody.innerHTML = '';
            
            if (!bankId) {{
                tbody.innerHTML = '<tr><td colspan="7" class="text-center" style="color: var(--text-muted); padding: 3rem; text-align: center;">Selecciona un banco en el filtro de arriba para visualizar las ofertas.</td></tr>';
                return;
            }}
            
            if (allBankData.length === 0) {{
                tbody.innerHTML = '<tr><td colspan="7" class="text-center" style="color: var(--text-muted); padding: 2rem; text-align: center;">No hay ofertas registradas para este banco.</td></tr>';
                return;
            }}
            
            let renderedCount = 0;
            
            allBankData.forEach((r, index) => {{
                const matchesName = r.name.toLowerCase().includes(searchText);
                const filteredSubOffers = r.offers.filter(o => {{
                    if (filterCat && o.category !== filterCat) {{
                        return false;
                    }}
                    if (filterDay) {{
                        const inDaysArray = o.days.includes(filterDay);
                        const inValidDaysText = o.valid_days && o.valid_days.toLowerCase().includes(filterDay);
                        const isTodosLosDias = o.valid_days && o.valid_days.toLowerCase().includes("todos los d");
                        
                        if (!inDaysArray && !inValidDaysText && !isTodosLosDias) {{
                            return false;
                        }}
                    }}
                    return true;
                }});
                
                if (matchesName && filteredSubOffers.length > 0) {{
                    renderedCount++;
                    
                    const hasModified = filteredSubOffers.some(o => o.status === 'modified');
                    const hasDeleted = filteredSubOffers.some(o => o.status === 'deleted');
                    const hasManual = filteredSubOffers.some(o => o.status === 'manual');
                    
                    let statusClass = "scraped";
                    let statusText = "Scraped";
                    if (hasDeleted) {{ statusClass = "deleted"; statusText = "Eliminado"; }}
                    else if (hasModified) {{ statusClass = "modified"; statusText = "Modificado"; }}
                    else if (hasManual) {{ statusClass = "manual"; statusText = "Manual"; }}
                    
                    const rowId = `restaurant-row-${{index}}`;
                    const detailId = `detail-row-${{index}}`;
                    
                    let subRows = '';
                    filteredSubOffers.forEach(o => {{
                        const isDeleted = o.status === 'deleted';
                        const expDisplay = o.expiration_date ? o.expiration_date : 'Indefinida';
                        
                        let daysDisplay = o.days.map(d => d.charAt(0).toUpperCase() + d.slice(1)).join(', ');
                        if (o.days.length === 7) daysDisplay = "Todos los días";
                        if (o.days.length === 0) daysDisplay = o.valid_days || "No especificado";
                        
                        let subStatus = "Scraped";
                        if (o.status === 'modified') subStatus = "Modificado";
                        if (o.status === 'manual') subStatus = "Manual";
                        if (o.status === 'deleted') subStatus = "Eliminado";
                        
                        let actionButtons = '';
                        const escapeJson = JSON.stringify(o).replace(/&/g, '&amp;').replace(/'/g, '&#39;').replace(/"/g, '&quot;');
                        if (o.status === 'deleted') {{
                            actionButtons = `<button type="button" class="btn-action btn-restore" onclick='deleteOrRestoreOffer(${{escapeJson}}, "restore", false)'>Restaurar</button>`;
                        }} else {{
                            actionButtons = `
                                <button type="button" class="btn-action btn-edit" onclick='editOffer(${{escapeJson}})'>Editar</button>
                            `;
                            const delType = (o.status === 'manual') ? 'manual' : 'scraped';
                            actionButtons += `
                                <button type="button" class="btn-action btn-delete" onclick='deleteOrRestoreOffer(${{escapeJson}}, "${{delType}}", true)'>Eliminar</button>
                            `;
                        }}
                        
                        const subRowClass = isDeleted ? 'class="row-deleted"' : '';
                        subRows += `
                            <tr ${{subRowClass}}>
                                <td class="font-bold" style="padding: 0.6rem 0.8rem;">${{o.discount_pct}}%</td>
                                <td style="padding: 0.6rem 0.8rem;">${{daysDisplay}}</td>
                                <td style="padding: 0.6rem 0.8rem;">${{expDisplay}}</td>
                                <td style="padding: 0.6rem 0.8rem;"><span class="badge badge-status status-${{o.status}}">${{subStatus}}</span></td>
                                <td style="padding: 0.6rem 0.8rem;" class="actions">${{actionButtons}}</td>
                            </tr>
                        `;
                    }});
                    
                    tbody.innerHTML += `
                        <tr id="${{rowId}}" class="restaurant-header-row" onclick="toggleDetails('${{detailId}}', this)" style="cursor: pointer;">
                            <td class="font-bold"><span class="toggle-arrow">▶</span> ${{r.name}}</td>
                            <td><span class="badge badge-${{r.category.toLowerCase()}}">${{r.category}}</span></td>
                            <td colspan="3" style="color: var(--text-muted); font-size: 0.85rem; font-style: italic;">
                                ${{filteredSubOffers.length}} oferta(s) filtrada(s)
                            </td>
                            <td><span class="badge badge-status status-${{statusClass}}">${{statusText}}</span></td>
                            <td style="color: var(--accent-purple); font-weight: 600; font-size: 0.85rem;">[ + Ver detalles ]</td>
                        </tr>
                        <tr id="${{detailId}}" class="restaurant-detail-row" style="display: none; background: rgba(0, 0, 0, 0.15);">
                            <td colspan="7" style="padding: 0.8rem 1.5rem;">
                                <table style="width: 100%; border: 1px solid var(--border-color); border-radius: 12px; background: rgba(0,0,0,0.4); overflow: hidden;">
                                    <thead>
                                        <tr style="background: rgba(255,255,255,0.02);">
                                            <th style="padding: 0.5rem 0.8rem; font-size: 0.7rem;">Descuento</th>
                                            <th style="padding: 0.5rem 0.8rem; font-size: 0.7rem;">Días</th>
                                            <th style="padding: 0.5rem 0.8rem; font-size: 0.7rem;">Vencimiento</th>
                                            <th style="padding: 0.5rem 0.8rem; font-size: 0.7rem;">Estado</th>
                                            <th style="padding: 0.5rem 0.8rem; font-size: 0.7rem;">Acciones</th>
                                        </tr>
                                    </thead>
                                    <tbody>
                                        ${{subRows}}
                                    </tbody>
                                </table>
                            </td>
                        </tr>
                    `;
                }}
            }});
            
            if (renderedCount === 0) {{
                tbody.innerHTML = '<tr><td colspan="7" class="text-center" style="color: var(--text-muted); padding: 3rem; text-align: center;">No hay ofertas que coincidan con los filtros seleccionados.</td></tr>';
            }}
        }}

        function editOffer(o) {{
            document.getElementById('form-title').textContent = "Modificar Oferta";
            document.getElementById('form-subtitle').textContent = "Aplica un override para modificar esta oferta";
            document.getElementById('edit-indicator').style.display = "inline-block";
            document.getElementById('submit-btn').textContent = "Guardar Cambios";
            document.getElementById('cancel-btn').style.display = "block";
            
            document.getElementById('edit_id').value = o.offer_id;
            document.getElementById('edit_source').value = (o.status === 'manual') ? 'manual' : 'scraped';
            document.getElementById('name').value = o.name;
            
            if (o.status !== 'manual') {{
                document.getElementById('name').readOnly = true;
                document.getElementById('name').style.opacity = '0.6';
            }} else {{
                document.getElementById('name').readOnly = false;
                document.getElementById('name').style.opacity = '1';
            }}
            
            if (o.category === 'Antojo') {{
                document.getElementById('cat-anto').checked = true;
            }} else {{
                document.getElementById('cat-rest').checked = true;
            }}
            
            document.getElementById('cuisine_type').value = o.cuisine_type || 'General';
            document.getElementById('bank_id').value = o.bank_id;
            document.getElementById('discount_pct').value = o.discount_pct;
            document.getElementById('expiration_date').value = o.expiration_date || '';
            
            selectDays(false);
            const checkboxes = document.querySelectorAll('input[name="days"]');
            checkboxes.forEach(cb => {{
                if (o.days.includes(cb.value)) {{
                    cb.checked = true;
                }}
            }});
            
            window.scrollTo({{ top: 0, behavior: 'smooth' }});
        }}

        function cancelEdit() {{
            document.getElementById('offer-form').reset();
            document.getElementById('edit_id').value = "";
            document.getElementById('edit_source').value = "manual";
            document.getElementById('name').readOnly = false;
            document.getElementById('name').style.opacity = '1';
            document.getElementById('form-title').textContent = "Agregar Oferta";
            document.getElementById('form-subtitle').textContent = "Crea una nueva oferta manual en overrides";
            document.getElementById('edit-indicator').style.display = "none";
            document.getElementById('submit-btn').textContent = "Guardar Oferta";
            document.getElementById('cancel-btn').style.display = "none";
            document.getElementById('expiration_date').value = "{default_exp}";
        }}

        // Modal Functions
        function openUncategorizedModal() {{
            document.getElementById('uncategorized-modal').style.display = 'flex';
            loadUncategorized('antojos_no_cuisine');
        }}

        function closeUncategorizedModal() {{
            document.getElementById('uncategorized-modal').style.display = 'none';
        }}

        function loadUncategorized(filterType) {{
            const tbody = document.getElementById('uncategorized-table-body');
            tbody.innerHTML = '<tr><td colspan="4" style="text-align: center; color: var(--text-muted); padding: 2rem;">Cargando locales...</td></tr>';
            
            fetch('/get_uncategorized?filter_type=' + filterType)
                .then(res => res.json())
                .then(data => {{
                    window.uncategorizedData = data;
                    renderUncategorizedList();
                }})
                .catch(err => {{
                    tbody.innerHTML = '<tr><td colspan="4" style="text-align: center; color: var(--error-color); padding: 2rem;">Error al cargar locales.</td></tr>';
                    console.error(err);
                }});
        }}

        function renderUncategorizedList() {{
            const searchVal = document.getElementById('modal-search').value.toLowerCase().trim();
            const tbody = document.getElementById('uncategorized-table-body');
            tbody.innerHTML = '';
            
            if (!window.uncategorizedData) return;
            const filtered = window.uncategorizedData.filter(r => r.name.toLowerCase().includes(searchVal));
            
            if (filtered.length === 0) {{
                tbody.innerHTML = '<tr><td colspan="4" style="text-align: center; color: var(--text-muted); padding: 2rem;">No se encontraron locales.</td></tr>';
                return;
            }}
            
            filtered.forEach(r => {{
                // Build category dropdown
                const categories = ["Restaurante", "Antojo", "Otros", "Online"];
                let catOptions = '';
                categories.forEach(c => {{
                    const selected = (r.category === c) ? 'selected' : '';
                    catOptions += `<option value="${{c}}" ${{selected}}>${{c}}</option>`;
                }});
                
                // Build cuisine types dropdown
                const cuisines = ["General", "Burger", "Pizza", "Sushi", "Pasteleria", "Chocolate", "Sandwich", "Pollo", "Cafe", "Heladeria", "Mexicana", "Carnes", "Panaderia", "Donas", "Galleta", "Pretzel", "Jugo", "Completos"];

                let cuisineOptions = '';
                cuisines.forEach(c => {{
                    const selected = (r.cuisine_type === c) ? 'selected' : '';
                    cuisineOptions += `<option value="${{c}}" ${{selected}}>${{c}}</option>`;
                }});
                
                tbody.innerHTML += `
                    <tr id="uncat-row-${{r.restaurant_id}}">
                        <td class="font-bold">${{r.name}}</td>
                        <td>
                            <select id="uncat-cat-${{r.restaurant_id}}" style="padding: 0.4rem; font-size: 0.85rem; width: 130px;">
                                ${{catOptions}}
                            </select>
                        </td>
                        <td>
                            <select id="uncat-cuisine-${{r.restaurant_id}}" style="padding: 0.4rem; font-size: 0.85rem; width: 130px;">
                                ${{cuisineOptions}}
                            </select>
                        </td>
                        <td>
                            <button class="btn-action btn-edit" id="btn-save-uncat-${{r.restaurant_id}}" onclick="saveUncategorized('${{r.restaurant_id}}', '${{r.name.replace(/'/g, "\\'")}}')">
                                Guardar
                            </button>
                            <span id="saved-uncat-${{r.restaurant_id}}" style="display: none; color: var(--success-color); font-weight: bold; font-size: 0.85rem;">✅ Guardado</span>
                        </td>
                    </tr>
                `;
            }});
        }}

        function saveUncategorized(resId, name) {{
            const category = document.getElementById(`uncat-cat-${{resId}}`).value;
            const cuisineType = document.getElementById(`uncat-cuisine-${{resId}}`).value;
            const btn = document.getElementById(`btn-save-uncat-${{resId}}`);
            const check = document.getElementById(`saved-uncat-${{resId}}`);
            
            btn.disabled = true;
            btn.textContent = "Guardando...";
            
            const bodyParams = new URLSearchParams();
            bodyParams.append('restaurant_id', resId);
            bodyParams.append('name', name);
            bodyParams.append('category', category);
            bodyParams.append('cuisine_type', cuisineType);
            
            fetch('/update_restaurant_category', {{
                method: 'POST',
                headers: {{
                    'Content-Type': 'application/x-www-form-urlencoded'
                }},
                body: bodyParams.toString()
            }})
            .then(res => {{
                if (res.ok) {{
                    btn.style.display = 'none';
                    check.style.display = 'inline';
                    // Update cache
                    if (window.uncategorizedData) {{
                        const found = window.uncategorizedData.find(item => item.restaurant_id === resId);
                        if (found) {{
                            found.category = category;
                            found.cuisine_type = cuisineType;
                        }}
                    }}
                }} else {{
                    res.text().then(errText => {{
                        alert('Error al guardar cambios: ' + (errText || res.statusText));
                    }});
                    btn.disabled = false;
                    btn.textContent = "Guardar";
                }}
            }})
            .catch(err => {{
                alert('Error de conexión.');
                btn.disabled = false;
                btn.textContent = "Guardar";
                console.error(err);
            }});
        }}

        function showStatusAlert(statusType, msg) {{
            const alertDiv = document.getElementById('status-alert');
            alertDiv.style.display = 'block';
            alertDiv.className = 'alert alert-' + statusType;
            alertDiv.textContent = msg;
        }}

        function deleteOrRestoreOffer(offer, actionType, requireConfirm) {{
            if (requireConfirm && !confirm('¿Seguro que deseas eliminar esta oferta?')) {{
                return;
            }}
            const bodyParams = new URLSearchParams();
            bodyParams.append('offer_id', offer.offer_id || '');
            bodyParams.append('type', actionType);
            bodyParams.append('bank_id', offer.bank_id || document.getElementById('filter_bank_id').value || '');
            bodyParams.append('name', offer.name || '');
            bodyParams.append('category', offer.category || 'Restaurante');
            bodyParams.append('cuisine_type', offer.cuisine_type || 'General');
            bodyParams.append('discount_pct', offer.discount_pct != null ? String(offer.discount_pct) : '0');
            bodyParams.append('expiration_date', offer.expiration_date || '');

            fetch('/delete', {{
                method: 'POST',
                headers: {{ 'Content-Type': 'application/x-www-form-urlencoded' }},
                body: bodyParams.toString()
            }})
            .then(res => res.json().then(data => ({{ ok: res.ok, data }})))
            .then(({{ ok, data }}) => {{
                showStatusAlert(data.status || (ok ? 'success' : 'error'), data.message || 'Operación completada.');
                const activeBank = data.bank_id || offer.bank_id || document.getElementById('filter_bank_id').value;
                if (activeBank) {{
                    loadOffers(activeBank);
                }}
            }})
            .catch(err => {{
                showStatusAlert('error', 'Error de conexión al procesar la solicitud.');
                console.error(err);
            }});
        }}

        const urlParams = new URLSearchParams(window.location.search);
        const status = urlParams.get('status');
        const message = urlParams.get('message');
        const bankId = urlParams.get('bank_id');
        
        if (status && message) {{
            showStatusAlert(status, decodeURIComponent(message));
        }}
        
        if (bankId) {{
            document.getElementById('filter_bank_id').value = bankId;
            loadOffers(bankId);
        }}
    </script>
</body>
</html>
"""
            self.wfile.write(html.encode('utf-8'))
        else:
            self.send_response(404)
            self.send_header('Content-type', 'text/plain; charset=utf-8')
            self.end_headers()
            self.wfile.write(b"Not Found")
            
    def do_POST(self):
        parsed_path = urlparse(self.path)

        # 0. Handle DELETE / RESTORE action (POST)
        if parsed_path.path == '/delete':
            bank_id = ''
            try:
                content_length = int(self.headers.get('Content-Length', 0))
                post_data = self.rfile.read(content_length).decode('utf-8')
                params = parse_qs(post_data)
                offer_id = params.get('offer_id', [''])[0].strip()
                action_type = params.get('type', [''])[0].strip()
                bank_id = params.get('bank_id', [''])[0].strip()
                name = params.get('name', [''])[0].strip()
                category = params.get('category', ['Restaurante'])[0].strip()
                cuisine_type = params.get('cuisine_type', ['General'])[0].strip()
                discount_pct = params.get('discount_pct', ['0'])[0].strip()
                expiration_date = params.get('expiration_date', [''])[0].strip()

                if not offer_id:
                    payload = {"status": "error", "message": "ID de oferta no válido.", "bank_id": bank_id}
                    self.send_response(400)
                    self.send_header('Content-type', 'application/json; charset=utf-8')
                    self.end_headers()
                    self.wfile.write(json.dumps(payload, ensure_ascii=False).encode('utf-8'))
                    return

                try:
                    discount_pct_int = int(discount_pct)
                except (ValueError, TypeError):
                    discount_pct_int = 0

                safe_offer_id = sanitize_sql_string(offer_id)
                status_msg = ""
                with OVERRIDES_LOCK:
                    if action_type == "restore":
                        delete_manual_offer_sql(offer_id)
                        status_msg = f"Cambios revertidos para '{name}'."
                    elif action_type == "manual":
                        delete_manual_offer_sql(offer_id)
                        status_msg = f"Oferta manual '{name}' eliminada con éxito."
                    else:
                        delete_manual_offer_sql(offer_id)

                        meta_payload = {
                            "offer_id": offer_id,
                            "type": "delete",
                            "name": name,
                            "bank_id": bank_id,
                            "category": category,
                            "cuisine_type": cuisine_type,
                            "discount_pct": discount_pct_int,
                            "expiration_date": expiration_date if expiration_date else None,
                            "days": []
                        }
                        meta_json = json.dumps(meta_payload, ensure_ascii=False)

                        sql_block = f"""-- [GUI_START_delete_{offer_id}]
-- META: {meta_json}
DELETE FROM fact_offers WHERE offer_id = '{safe_offer_id}';
-- [GUI_END_delete_{offer_id}]
"""
                        with open(OVERRIDES_PATH, 'a', encoding='utf-8') as f:
                            f.write("\n" + sql_block)
                        status_msg = f"Oferta '{name}' excluida."

                    print("Applying override change. Re-consolidating database...")
                    result = subprocess.run(
                        [sys.executable, RUN_V2_PATH],
                        capture_output=True,
                        text=True,
                        encoding='utf-8',
                        errors='replace',
                    )
                if result.returncode == 0:
                    status_msg += " Base de datos consolidada."
                    status = "success"
                    http_code = 200
                else:
                    detail = (result.stderr or result.stdout or f"exit code {result.returncode}").strip()[:300]
                    status_msg += f" ERROR: La consolidación falló: {detail}"
                    status = "error"
                    http_code = 500
            except Exception as e:
                status_msg = f"Error al procesar eliminación: {e}"
                status = "error"
                http_code = 500

            payload = {"status": status, "message": status_msg, "bank_id": bank_id}
            self.send_response(http_code)
            self.send_header('Content-type', 'application/json; charset=utf-8')
            self.end_headers()
            self.wfile.write(json.dumps(payload, ensure_ascii=False).encode('utf-8'))
            return

        # 1. Update Restaurant Category Endpoint
        if parsed_path.path == '/update_restaurant_category':
            try:
                content_length = int(self.headers.get('Content-Length', 0))
                post_data = self.rfile.read(content_length).decode('utf-8')
                params = parse_qs(post_data)

                res_id = params.get('restaurant_id', [''])[0].strip()
                name = params.get('name', [''])[0].strip()
                category = params.get('category', ['Otros'])[0].strip()
                cuisine_type = params.get('cuisine_type', ['General'])[0].strip()

                if not res_id:
                    raise ValueError("Falta restaurant_id")

                # Create metadata payload
                meta_payload = {
                    "offer_id": res_id, # Reuses the block ID matching delete pattern
                    "type": "restaurant_update",
                    "name": name,
                    "category": category,
                    "cuisine_type": cuisine_type
                }
                meta_json = json.dumps(meta_payload, ensure_ascii=False)
                safe_res_id = sanitize_sql_string(res_id)

                sql_block = f"""-- [GUI_START_{res_id}]
-- META: {meta_json}
UPDATE dim_restaurants SET category = '{sanitize_sql_string(category)}', cuisine_type = '{sanitize_sql_string(cuisine_type)}' WHERE restaurant_id = '{safe_res_id}';
-- [GUI_END_{res_id}]
"""

                with OVERRIDES_LOCK:
                    # Delete existing block for this restaurant in overrides (if any)
                    delete_manual_offer_sql(res_id)

                    if not os.path.exists(OVERRIDES_PATH):
                        with open(OVERRIDES_PATH, 'w', encoding='utf-8') as f:
                            f.write(sql_block)
                    else:
                        with open(OVERRIDES_PATH, 'r', encoding='utf-8') as f:
                            content = f.read()
                        with open(OVERRIDES_PATH, 'w', encoding='utf-8') as f:
                            f.write(content + "\n" + sql_block)

                    print("Re-consolidating database after restaurant classification update...")
                    result = subprocess.run(
                        [sys.executable, RUN_V2_PATH],
                        capture_output=True,
                        text=True,
                        encoding='utf-8',
                        errors='replace',
                    )
                if result.returncode != 0:
                    detail = (result.stderr or result.stdout or f"exit code {result.returncode}").strip()[:300]
                    raise RuntimeError(f"Consolidación falló: {detail}")

                self.send_response(200)
                self.send_header('Content-type', 'text/plain')
                self.end_headers()
                self.wfile.write(b"Success")
            except Exception as e:
                import traceback
                traceback.print_exc()
                self.send_response(500)
                self.end_headers()
                self.wfile.write(str(e).encode('utf-8'))
            return

        # 2. Add/Edit Offer Endpoint
        if parsed_path.path == '/add':
            bank_id = ""
            try:
                content_length = int(self.headers.get('Content-Length', 0))
                post_data = self.rfile.read(content_length).decode('utf-8')
                params = parse_qs(post_data)

                # Parse Fields
                edit_id = params.get('edit_id', [''])[0].strip()
                edit_source = params.get('edit_source', ['manual'])[0].strip()
                name = params.get('name', [''])[0].strip()
                category = params.get('category', ['Restaurante'])[0]
                cuisine_type = params.get('cuisine_type', [''])[0]
                bank_id = params.get('bank_id', [''])[0]
                discount_pct_str = params.get('discount_pct', [''])[0]
                expiration_date = params.get('expiration_date', [''])[0]
                selected_days = params.get('days', [])
                run_pipeline = 'run_pipeline' in params

                if not name or not bank_id or not discount_pct_str:
                    raise ValueError("Faltan campos obligatorios.")

                discount_pct = int(discount_pct_str)

                # Normalize & Sanitize
                safe_name = sanitize_sql_string(name)
                safe_category = sanitize_sql_string(category)
                safe_bank_id = sanitize_sql_string(bank_id)
                norm_name = normalize_name(name)
                res_id = hashlib.md5(norm_name.encode('utf-8')).hexdigest()
                card_type = DEFAULT_CARDS.get(bank_id, f"{bank_id}_general")
                safe_card_type = sanitize_sql_string(card_type)

                # Format Expiration SQL
                if expiration_date:
                    exp_sql = f"DATE '{sanitize_sql_string(expiration_date)}'"
                else:
                    exp_sql = "NULL"

                # Days booleans
                days_flag = {
                    "lunes": "FALSE", "martes": "FALSE", "miercoles": "FALSE",
                    "jueves": "FALSE", "viernes": "FALSE", "sabado": "FALSE", "domingo": "FALSE"
                }
                for day in selected_days:
                    if day in days_flag:
                        days_flag[day] = "TRUE"

                # Valid days string representation
                all_weekdays = ["lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo"]
                spanish_days = {
                    "lunes": "Lunes", "martes": "Martes", "miercoles": "Miércoles",
                    "jueves": "Jueves", "viernes": "Viernes", "sabado": "Sábado", "domingo": "Domingo"
                }

                if len(selected_days) == 7:
                    valid_days_str = "Todos los días"
                elif len(selected_days) == 0:
                    valid_days_str = "No especificado"
                else:
                    active_sorted = [spanish_days[d] for d in all_weekdays if d in selected_days]
                    if len(active_sorted) == 2:
                        valid_days_str = f"{active_sorted[0]} y {active_sorted[1]}"
                    else:
                        valid_days_str = ", ".join(active_sorted)

                # Generate block based on type
                if edit_id and edit_source == "scraped":
                    offer_id = edit_id
                    safe_offer_id = sanitize_sql_string(offer_id)

                    meta_payload = {
                        "offer_id": offer_id,
                        "type": "update",
                        "name": name,
                        "category": category,
                        "cuisine_type": cuisine_type,
                        "bank_id": bank_id,
                        "discount_pct": discount_pct,
                        "expiration_date": expiration_date if expiration_date else None,
                        "days": selected_days
                    }
                    meta_json = json.dumps(meta_payload, ensure_ascii=False)

                    sql_block = f"""-- [GUI_START_update_{offer_id}]
-- META: {meta_json}
UPDATE fact_offers SET
    discount_pct = {discount_pct},
    valid_days = '{valid_days_str}',
    expiration_date = {exp_sql},
    d_lunes = {days_flag["lunes"]}, d_martes = {days_flag["martes"]}, d_miercoles = {days_flag["miercoles"]},
    d_jueves = {days_flag["jueves"]}, d_viernes = {days_flag["viernes"]}, d_sabado = {days_flag["sabado"]}, d_domingo = {days_flag["domingo"]}
WHERE offer_id = '{safe_offer_id}';
-- [GUI_END_update_{offer_id}]
"""
                else:
                    if edit_id:
                        offer_id = edit_id
                    else:
                        days_key = "_".join(sorted(selected_days))
                        offer_source_key = f"{bank_id}_{norm_name}_{discount_pct}_{days_key}_{expiration_date}_{int(datetime.datetime.now().timestamp())}"
                        offer_id = hashlib.md5(offer_source_key.encode('utf-8')).hexdigest()

                    safe_offer_id = sanitize_sql_string(offer_id)
                    safe_cuisine = f"'{sanitize_sql_string(cuisine_type)}'" if cuisine_type else "NULL"

                    meta_payload = {
                        "offer_id": offer_id,
                        "type": "insert",
                        "name": name,
                        "category": category,
                        "cuisine_type": cuisine_type,
                        "bank_id": bank_id,
                        "discount_pct": discount_pct,
                        "expiration_date": expiration_date if expiration_date else None,
                        "days": selected_days
                    }
                    meta_json = json.dumps(meta_payload, ensure_ascii=False)

                    sql_block = f"""-- [GUI_START_{offer_id}]
-- META: {meta_json}
INSERT INTO dim_restaurants (restaurant_id, name, normalized_name, category, cuisine_type)
VALUES ('{res_id}', '{safe_name}', '{norm_name}', '{safe_category}', {safe_cuisine})
ON CONFLICT (restaurant_id) DO UPDATE SET 
    category = EXCLUDED.category, 
    cuisine_type = COALESCE(EXCLUDED.cuisine_type, dim_restaurants.cuisine_type);

INSERT INTO fact_offers (
    offer_id, restaurant_id, bank_id, card_type_id, location_id, 
    valid_days, discount_pct, expiration_date, address, conditions, scraped_at,
    d_lunes, d_martes, d_miercoles, d_jueves, d_viernes, d_sabado, d_domingo
) VALUES (
    '{safe_offer_id}',
    '{res_id}',
    '{safe_bank_id}',
    '{safe_card_type}',
    'all',
    '{valid_days_str}',
    {discount_pct},
    {exp_sql},
    'Santiago',
    'Manual Insert GUI',
    CURRENT_TIMESTAMP::VARCHAR,
    {days_flag["lunes"]}, {days_flag["martes"]}, {days_flag["miercoles"]},
    {days_flag["jueves"]}, {days_flag["viernes"]}, {days_flag["sabado"]}, {days_flag["domingo"]}
) ON CONFLICT (offer_id) DO UPDATE SET
    valid_days = EXCLUDED.valid_days,
    discount_pct = EXCLUDED.discount_pct,
    expiration_date = EXCLUDED.expiration_date,
    d_lunes = EXCLUDED.d_lunes, d_martes = EXCLUDED.d_martes, d_miercoles = EXCLUDED.d_miercoles,
    d_jueves = EXCLUDED.d_jueves, d_viernes = EXCLUDED.d_viernes, d_sabado = EXCLUDED.d_sabado, d_domingo = EXCLUDED.d_domingo;
-- [GUI_END_{offer_id}]
"""

                with OVERRIDES_LOCK:
                    # Write/Update overrides file
                    if not os.path.exists(OVERRIDES_PATH):
                        with open(OVERRIDES_PATH, 'w', encoding='utf-8') as f:
                            f.write(sql_block)
                    else:
                        with open(OVERRIDES_PATH, 'r', encoding='utf-8') as f:
                            content = f.read()

                        if edit_id:
                            pattern = re.compile(
                                r'--\s*\[GUI_START_(?:update_)?'
                                + re.escape(edit_id)
                                + r'\].*?--\s*\[GUI_END_(?:update_)?'
                                + re.escape(edit_id)
                                + r'\]\n?',
                                re.DOTALL,
                            )
                            if pattern.search(content):
                                new_content = pattern.sub(lambda _: sql_block + "\n", content)
                            else:
                                new_content = content + "\n" + sql_block
                        else:
                            new_content = content + "\n" + sql_block

                        with open(OVERRIDES_PATH, 'w', encoding='utf-8') as f:
                            f.write(new_content)

                    status_msg = f"Oferta para '{name}' guardada correctamente."
                    redirect_status = "success"

                    # Optional Pipeline Run
                    if run_pipeline:
                        print(f"Re-consolidating database... running {RUN_V2_PATH}")
                        result = subprocess.run(
                            [sys.executable, RUN_V2_PATH],
                            capture_output=True,
                            text=True,
                            encoding='utf-8',
                            errors='replace',
                        )
                        if result.returncode == 0:
                            status_msg += " Base de datos consolidada con éxito."
                        else:
                            detail = (result.stderr or result.stdout or f"exit code {result.returncode}").strip()[:300]
                            status_msg += f" ERROR: La consolidación falló: {detail}"
                            redirect_status = "error"

                self.send_response(303)
                self.send_header('Location', f'/?status={redirect_status}&message={quote(status_msg)}&bank_id={bank_id}')
                self.end_headers()
                
            except Exception as e:
                import traceback
                traceback.print_exc()
                err_msg = f"Error al guardar: {str(e)}"
                self.send_response(303)
                self.send_header('Location', f'/?status=error&message={quote(err_msg)}&bank_id={bank_id}')
                self.end_headers()

def run_server():
    server = ThreadedHTTPServer(('localhost', PORT), RequestHandler)
    print(f"\n==================================================")
    print(f"🚀 Servidor de carga manual corriendo en: http://localhost:{PORT}")
    print(f"Abre esta URL en tu navegador para ingresar ofertas.")
    print(f"Presiona Ctrl+C para detener el servidor.")
    print(f"==================================================\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nServidor detenido.")
        sys.exit(0)

if __name__ == '__main__':
    try:
        import webbrowser
        webbrowser.open(f'http://localhost:{PORT}')
    except Exception:
        pass
    run_server()
