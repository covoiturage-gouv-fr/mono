from django.test import SimpleTestCase, override_settings


class HealthTests(SimpleTestCase):
    def test_healthz_answers_without_database(self):
        response = self.client.get("/healthz")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, b"ok")

    @override_settings(ALLOWED_HOSTS=["landing.example.test"], SECURE_SSL_REDIRECT=True)
    def test_healthz_answers_for_a_pod_ip_host_without_redirect(self):
        response = self.client.get("/healthz", HTTP_HOST="10.0.0.5:8000")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, b"ok")
        self.assertEqual(response.headers["Content-Type"], "text/plain")

    @override_settings(ALLOWED_HOSTS=["landing.example.test"])
    def test_other_paths_still_check_the_host(self):
        self.assertEqual(self.client.get("/", HTTP_HOST="10.0.0.5:8000").status_code, 400)
