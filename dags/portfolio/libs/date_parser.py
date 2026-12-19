import re
from datetime import datetime
from typing import List, Optional

MONTH_MAP = {
    "enero": "01", "febrero": "02", "marzo": "03", "abril": "04",
    "mayo": "05", "junio": "06", "julio": "07", "agosto": "08",
    "septiembre": "09", "octubre": "10", "noviembre": "11", "diciembre": "12",
    "nero": "01", "ebrero": "02", "arzo": "03", "bril": "04", "ayo": "05", "unio": "06",
    "ulio": "07", "gosto": "08", "eptiembre": "09", "ctubre": "10", "oviembre": "11", "iciembre": "12"
}

DAYS_REAL = ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado', 'Domingo']
DAYS_NORM = ['Lunes', 'Martes', 'Miercoles', 'Jueves', 'Viernes', 'Sabado', 'Domingo']

def parse_spanish_date(text: str) -> Optional[str]:
    """
    Extracts and normalizes a Spanish date from text to 'YYYY-MM-DD'.
    Handles formats like:
      - 'hasta el 30 de junio de 2026'
      - 'al 28 de febrero de 2026'
      - '31 de marzo' (defaults to current/2026 year)
      - '28-02-2026'
    """
    if not text:
        return None
    
    text = text.lower().strip()
    
    # Try DD-MM-YYYY format first
    digits_match = re.search(r'(\d{2})[-/](\d{2})[-/](\d{4})', text)
    if digits_match:
        d, m, y = digits_match.groups()
        return f"{y}-{m}-{d}"
        
    # Standard Spanish long date matching
    date_match = re.search(r'(?:hasta el|al|del|desde el)?\s*(\d{1,2})\s+de\s+([a-z]+)(?:\s+de\s+|\s+del\s+año\s+|\s+)?(20\d\d)?', text)
    if date_match:
        day = date_match.group(1).zfill(2)
        month_str = date_match.group(2)
        year = date_match.group(3) or str(datetime.now().year)
        
        month_key = next((m for m in MONTH_MAP if m in month_str), None)
        if month_key:
            return f"{year}-{MONTH_MAP[month_key]}-{day}"
            
    return None

def parse_days_from_text(text: str) -> List[str]:
    """
    Parses natural language day ranges/lists into a list of normalized weekday names.
    Examples:
      - 'Lunes a Viernes' -> ['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes']
      - 'Sábados y Domingos' -> ['Sábado', 'Domingo']
    """
    if not text:
        return []
        
    text = text.lower()
    text = text.replace('á', 'a').replace('é', 'e').replace('í', 'i').replace('ó', 'o').replace('ú', 'u')
    
    if 'todos los dias' in text or 'diariamente' in text or 'toda la semana' in text:
        return DAYS_REAL.copy()
        
    found_days = set()
    parts = re.split(r'\s+y\s+|,\s*', text)
    
    for part in parts:
        part = part.strip()
        range_match = re.search(r'(lunes|martes|miercoles|jueves|viernes|sabado|domingo)\s+a\s+(lunes|martes|miercoles|jueves|viernes|sabado|domingo)', part)
        
        if range_match:
            start_day = range_match.group(1).capitalize()
            end_day = range_match.group(2).capitalize()
            try:
                start_idx = DAYS_NORM.index(start_day)
                end_idx = DAYS_NORM.index(end_day)
                if start_idx <= end_idx:
                    found_days.update(DAYS_REAL[start_idx:end_idx+1])
                else:
                    found_days.update(DAYS_REAL[start_idx:] + DAYS_REAL[:end_idx+1])
            except ValueError:
                pass
        else:
            for idx, day in enumerate(DAYS_NORM):
                if day.lower() in part:
                    found_days.update([DAYS_REAL[idx]])

    return sorted(list(found_days), key=lambda d: DAYS_REAL.index(d))
