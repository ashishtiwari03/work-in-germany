import unittest
from unittest.mock import patch

from scripts import scraper


class SmartRecruitersTest(unittest.TestCase):
    @patch.object(scraper.SESSION, "get")
    def test_public_links_instead_of_api_references(self, get):
        company = {"name": "Continental", "company_id": "Continental"}
        posting = {
            "id": "123",
            "name": "Engineer",
            "location": {"country": "DE", "city": "Berlin"},
            "ref": "https://api.smartrecruiters.com/v1/companies/Continental/postings/123",
        }
        public_url = "https://jobs.smartrecruiters.com/Continental/456-engineer"
        get.return_value.json.return_value = {
            "content": [posting, {**posting, "id": "456", "postingUrl": public_url}]
        }

        jobs = scraper.scrape_smartrecruiters(company, {"categories": {}})

        self.assertEqual(jobs[0]["url"], "https://jobs.smartrecruiters.com/Continental/123")
        self.assertEqual(jobs[1]["url"], public_url)
        get.assert_called_once()
