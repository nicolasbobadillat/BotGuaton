import json
import logging
import time
import os
import sys

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

# Add parent directory to path so we can import the scraper
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import liderbci_scraper

# Configure Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Constants
OUTPUT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'json', 'liderbci.json')

def setup_local_driver():
    options = Options()
    options.add_argument("--headless=new")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_argument("user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
    options.add_argument("--window-size=1920,1080")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option('useAutomationExtension', False)

    logger.info("Initializing local ChromeDriver...")
    driver = webdriver.Chrome(options=options)
    driver.set_page_load_timeout(30)
    return driver

# Patch setup_driver to force local run
liderbci_scraper.setup_driver = setup_local_driver

if __name__ == "__main__":
    logger.info("Starting LOCAL LIDER BCI Scraper...")
    items = liderbci_scraper.scrape_liderbci()
    if items:
        target = os.path.abspath(OUTPUT_FILE)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "w", encoding="utf-8") as f:
            json.dump(items, f, indent=4, ensure_ascii=False)
        logger.info(f"✅ Saved {len(items)} items to {target}")
    else:
        logger.error("No items found!")
