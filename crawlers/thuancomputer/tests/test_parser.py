"""Offline regression tests using reduced HTML captured from the retailer."""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import requests

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from config.categories import CATEGORIES
from src.crawler import build_session, crawl_category, fetch_html
from src.parser import parse_listing, parse_product_detail, next_page, normalize_url, money

FIXTURES = PROJECT_ROOT / "tests/fixtures"


class ParserTests(unittest.TestCase):
    def setUp(self):
        self.listing = (FIXTURES / "listing.html").read_text(encoding="utf-8")
        self.detail = (FIXTURES / "detail.html").read_text(encoding="utf-8")
        self.url = CATEGORIES["laptop"]["url"]

    def test_listing_uses_product_cards_and_public_price(self):
        products = parse_listing(self.listing, "laptop", self.url)
        self.assertEqual(len(products), 1)
        self.assertEqual(products[0]["price"], 13890000)
        self.assertEqual(products[0]["original_price"], 15560000)
        self.assertEqual(products[0]["category"], "laptop")
        self.assertTrue(products[0]["image_url"].startswith("https://"))
        self.assertTrue(products[0]["product_url"].startswith("https://"))
        self.assertEqual(next_page(self.listing, self.url), "https://thuancomputer.com/laptop/page/2/")

    def test_detail_enrichment(self):
        product = parse_listing(self.listing, "laptop", self.url)[0]
        record = parse_product_detail(self.detail, product)
        self.assertEqual(record["sku"], "20830")
        self.assertEqual(record["price"], 13890000)
        self.assertTrue(record["specifications"])
        self.assertIn("description", record)
        self.assertNotIn("stock_quantity", record)  # Availability is not an exact quantity.
        self.assertGreater(record["discount_percent"], 0)

    def test_jsonld_graph_offer_and_preorder(self):
        html = '<h1>Test</h1><script type="application/ld+json">{"@graph":['
        html += '{"@type":["Product"],"name":"Test","sku":"SKU","offers":'
        html += '[{"price":"99000","availability":"https://schema.org/PreOrder"}]}]}</script>'
        record = parse_product_detail(html, {"product_url": self.url + "/test"})
        self.assertEqual(record["price"], 99000)
        self.assertTrue(record["is_pre_order"])

    def test_bad_jsonld_and_missing_detail(self):
        record = parse_product_detail('<h1>Test</h1><script type="application/ld+json">bad</script>',
                                      {"product_url": self.url, "price": 5})
        self.assertEqual(record["price"], 5)
        with self.assertRaises(ValueError):
            parse_product_detail("<html>blocked</html>", {"product_url": self.url})

    def test_current_card_markup_is_parsed(self):
        # 2026-12-08: the live listing renders article.at cards.
        html = ('<article class="at"><div class="at-im">'
                '<a class="ia" href="/laptop-asus-vivobook-14-x1404v/">'
                '<img src="https://cdn.thuancomputer.com/laptop.png"></a></div>'
                '<div class="at-tx"><h3><a href="/laptop-asus-vivobook-14-x1404v/">'
                'Laptop ASUS Vivobook 14</a></h3><div class="pp"><del>17.999.000 ₫</del>'
                '<b>15.890.000 ₫</b></div><button data-pid="20824"></button></div></article>')
        products = parse_listing(html, "laptop", self.url)
        self.assertEqual(len(products), 1)
        record = products[0]
        self.assertEqual(record["product_url"], "https://thuancomputer.com/laptop-asus-vivobook-14-x1404v/")
        self.assertEqual(record["price"], 15890000)
        self.assertEqual(record["original_price"], 17999000)
        self.assertEqual(record["product_id"], "20824")
        self.assertTrue(record["image_url"].startswith("https://cdn.thuancomputer.com/"))

    def test_current_cards_ignore_category_navigation(self):
        html = '<a href="/laptop-gaming/">Laptop Gaming</a><div class="cp-tiles"></div>'
        self.assertEqual(parse_listing(html, "laptop", self.url), [])

    def test_urls_and_unknown_prices(self):
        for url in ["javascript:void(0)", "https://example.test/product",
                    "https://127.0.0.1/product", "https://evil.thuancomputer.com/p",
                    "https://thuancomputer.com@example.test/p", "http://thuancomputer.com/p",
                    "https://thuancomputer.com:invalid/p", "https://[broken/p"]:
            with self.subTest(url=url):
                self.assertIsNone(normalize_url(url))
        self.assertIsNone(money("Liên hệ"))
        self.assertIsNone(money("100 - 200"))
        self.assertEqual(money("12.990.000 ₫"), 12990000)
        self.assertEqual(money("12,990,000 ₫"), 12990000)


class CrawlerTests(unittest.TestCase):
    setUp = ParserTests.setUp
    def test_cached_pagination_stops_on_duplicate_products(self):
        with tempfile.TemporaryDirectory(dir=PROJECT_ROOT / "tests") as tmp:
            folder = Path(tmp) / "laptop"
            folder.mkdir()
            for number in [1, 2]:
                (folder / f"page-{number:04d}.html").write_text(self.listing, encoding="utf-8")
            with patch("src.crawler.fetch_html") as fetch:
                records = crawl_category("laptop", self.url, tmp, None,
                                         max_pages=3, parse_only=True)
                self.assertEqual(len(records), 1)
                fetch.assert_not_called()

    def test_empty_listing_is_an_error(self):
        with tempfile.TemporaryDirectory(dir=PROJECT_ROOT / "tests") as tmp:
            with patch("src.crawler.fetch_html", return_value="<html></html>"):
                with self.assertRaises(ValueError):
                    crawl_category("laptop", self.url, tmp, None, max_pages=1)

    def test_product_limit(self):
        with tempfile.TemporaryDirectory(dir=PROJECT_ROOT / "tests") as tmp:
            with patch("src.crawler.fetch_html", return_value=self.listing) as fetch:
                records = crawl_category("laptop", self.url, tmp, None, max_products=1)
                self.assertEqual(len(records), 1)
                self.assertEqual(fetch.call_count, 1)

    def test_transient_error_retries(self):
        with build_session() as session:
            response = requests.Response()
            response.status_code = 200
            response._content = b"<html>ok</html>"
            with patch.object(session, "get", side_effect=[requests.ConnectionError("offline"), response]) as get:
                with patch("src.crawler.time.sleep"):
                    self.assertEqual(fetch_html(self.url, session, delay=0), "<html>ok</html>")
                self.assertEqual(get.call_count, 2)

    def test_redirect_outside_domain_rejected(self):
        response = requests.Response()
        response.status_code = 302
        response.url = self.url
        response.headers["Location"] = "https://example.test/product"
        with build_session() as session:
            with patch.object(session, "get", return_value=response) as get:
                with self.assertRaises(ValueError):
                    fetch_html(self.url, session, delay=0)
                self.assertEqual(get.call_count, 1)

    def test_not_found_does_not_retry(self):
        response = requests.Response()
        response.status_code = 404
        with build_session() as session:
            with patch.object(session, "get", return_value=response) as get:
                with self.assertRaises(requests.HTTPError):
                    fetch_html(self.url, session, delay=0)
                self.assertEqual(get.call_count, 1)


if __name__ == "__main__":
    unittest.main()
