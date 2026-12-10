from django.test import SimpleTestCase


class HealthTests(SimpleTestCase):
    def test_healthz_answers_without_database(self):
        response = self.client.get("/healthz")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, b"ok")
