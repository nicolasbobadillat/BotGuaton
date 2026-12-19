"""
Run Banco Security scraper locally.
No Selenium needed — uses requests + BeautifulSoup only.
"""
import os
import sys
import logging

# Add parent dir so we can import the scraper
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import bancosecurity_scraper

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Override output path to write to dags/json/
OUTPUT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'json', 'bancosecurity.json')

if __name__ == "__main__":
    logger.info("Starting LOCAL Banco Security Scraper...")
    try:
        import json
        items = bancosecurity_scraper.scrape_bancosecurity()
        if items:
            os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)
            with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
                json.dump(items, f, ensure_ascii=False, indent=2)
            logger.info(f"✅ Scraped {len(items)} items → {OUTPUT_FILE}")
        else:
            logger.error("No items found!")
    except Exception as e:
        logger.critical(f"FATAL ERROR: {e}", exc_info=True)
