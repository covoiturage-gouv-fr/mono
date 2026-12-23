from django.test import SimpleTestCase

from .settings_helper import run_manage, run_settings

HTTPS_NAMES = ["SECURE_HSTS_SECONDS", "SECURE_SSL_REDIRECT", "SECURE_PROXY_SSL_HEADER"]


class HttpsDefaultsTest(SimpleTestCase):
    def test_https_enables_hsts_redirect_and_forwarded_proto(self):
        values, _ = run_settings(HTTPS_NAMES, HOST_PROTO="https", DEBUG="true")

        self.assertEqual(values["SECURE_HSTS_SECONDS"], 31536000)
        self.assertTrue(values["SECURE_SSL_REDIRECT"])
        self.assertEqual(values["SECURE_PROXY_SSL_HEADER"], ["HTTP_X_FORWARDED_PROTO", "https"])

    def test_http_keeps_everything_off(self):
        values, _ = run_settings(HTTPS_NAMES, HOST_PROTO="http", DEBUG="true")

        self.assertEqual(values["SECURE_HSTS_SECONDS"], 0)
        self.assertFalse(values["SECURE_SSL_REDIRECT"])
        self.assertIsNone(values["SECURE_PROXY_SSL_HEADER"])

    def test_environment_overrides_the_https_defaults(self):
        values, _ = run_settings(
            HTTPS_NAMES,
            HOST_PROTO="https",
            DEBUG="true",
            SECURE_HSTS_SECONDS="3600",
            SECURE_SSL_REDIRECT="false",
            USE_X_FORWARDED_PROTO="false",
        )

        self.assertEqual(values["SECURE_HSTS_SECONDS"], 3600)
        self.assertFalse(values["SECURE_SSL_REDIRECT"])
        self.assertIsNone(values["SECURE_PROXY_SSL_HEADER"])


class MediaStorageTest(SimpleTestCase):
    prod = {"DEBUG": "false", "HOST_PROTO": "http"}

    def test_production_without_media_storage_refuses_to_start(self):
        values, stderr = run_settings(["STORAGES"], **self.prod)

        self.assertIsNone(values)
        self.assertIn("ImproperlyConfigured", stderr)

    def test_production_with_s3_or_database_storage_starts(self):
        s3 = {"S3_HOST": "s3.example.test", "S3_BUCKET_NAME": "bkt", "S3_KEY_ID": "k", "S3_KEY_SECRET": "s"}
        self.assertIsNotNone(run_settings(["STORAGES"], **self.prod, **s3)[0])
        self.assertIsNotNone(run_settings(["STORAGES"], **self.prod, SF_USE_DB_STORAGE="true")[0])

    def test_debug_uses_the_filesystem(self):
        self.assertIsNotNone(run_settings(["STORAGES"], DEBUG="true")[0])

    def test_collectstatic_does_not_need_media_storage(self):
        result = run_manage("collectstatic", "--no-input", "--dry-run", **self.prod)

        self.assertEqual(result.returncode, 0, result.stderr)


class S3AddressingTest(SimpleTestCase):
    s3 = {"DEBUG": "true", "S3_HOST": "s3.example.test", "S3_BUCKET_NAME": "bkt", "S3_KEY_ID": "k", "S3_KEY_SECRET": "s"}

    def load(self, **env):
        return run_settings(["STORAGES", "CSP_PUBLIC", "CSP_ADMIN"], **{**self.s3, **env})

    def test_default_is_virtual_style_on_the_bucket_host(self):
        values, _ = self.load()

        self.assertEqual(values["STORAGES"]["default"]["OPTIONS"]["addressing_style"], "virtual")
        for csp in ("CSP_PUBLIC", "CSP_ADMIN"):
            self.assertIn("https://bkt.s3.example.test", values[csp]["img-src"])
            self.assertNotIn("https://s3.example.test", values[csp]["img-src"])

    def test_path_style_must_be_explicit_and_uses_the_bare_host(self):
        values, _ = self.load(S3_ADDRESSING_STYLE="path")

        self.assertEqual(values["STORAGES"]["default"]["OPTIONS"]["addressing_style"], "path")
        for csp in ("CSP_PUBLIC", "CSP_ADMIN"):
            self.assertIn("https://s3.example.test", values[csp]["img-src"])
            self.assertNotIn("https://bkt.s3.example.test", values[csp]["img-src"])

    def test_virtual_style_uses_the_bucket_host_origin(self):
        values, _ = self.load(S3_ADDRESSING_STYLE="virtual", S3_PROTOCOL="http")

        self.assertEqual(values["STORAGES"]["default"]["OPTIONS"]["addressing_style"], "virtual")
        for csp in ("CSP_PUBLIC", "CSP_ADMIN"):
            self.assertIn("http://bkt.s3.example.test", values[csp]["img-src"])
            self.assertNotIn("http://s3.example.test", values[csp]["img-src"])

    def test_invalid_style_refuses_to_start(self):
        values, stderr = self.load(S3_ADDRESSING_STYLE="auto")

        self.assertIsNone(values)
        self.assertIn("S3_ADDRESSING_STYLE", stderr)


    def test_invalid_values_refuse_to_start(self):
        cases = [
            ("S3_BUCKET_NAME", "a b;c"),
            ("S3_BUCKET_NAME", "B_ucket"),
            ("S3_HOST", "s3.example.test; img-src *"),
            ("S3_HOST", "s3.example.test/path"),
            ("S3_PROTOCOL", "ftp"),
        ]
        for name, value in cases:
            with self.subTest(name=name, value=value):
                values, stderr = self.load(**{name: value})

                self.assertIsNone(values)
                self.assertIn(name, stderr)

    def test_http_is_refused_outside_debug(self):
        values, stderr = self.load(DEBUG="false", HOST_PROTO="http", S3_PROTOCOL="http")

        self.assertIsNone(values)
        self.assertIn("S3_PROTOCOL", stderr)

    def test_valid_host_with_port_is_accepted(self):
        values, _ = self.load(S3_HOST="minio.local:9000", S3_PROTOCOL="http")

        self.assertIsNotNone(values)


class DatabaseTlsTest(SimpleTestCase):
    def options(self, **env):
        values, _ = run_settings(["DATABASES"], **env)
        return values["DATABASES"]["default"].get("OPTIONS", {})

    def test_tls_required_outside_debug(self):
        self.assertEqual(self.options(DEBUG="false", SF_USE_DB_STORAGE="true").get("sslmode"), "require")

    def test_tls_not_required_in_debug(self):
        self.assertNotIn("sslmode", self.options(DEBUG="true"))

    def test_environment_overrides_the_default(self):
        env = {"DEBUG": "false", "SF_USE_DB_STORAGE": "true", "DATABASE_SSL_REQUIRE": "false"}
        self.assertNotIn("sslmode", self.options(**env))
        self.assertEqual(self.options(DEBUG="true", DATABASE_SSL_REQUIRE="true").get("sslmode"), "require")


class TwoFactorTest(SimpleTestCase):
    def required(self, **env):
        values, _ = run_settings(["WAGTAIL_2FA_REQUIRED"], **env)
        return values["WAGTAIL_2FA_REQUIRED"]

    def test_required_outside_debug_without_header_auth(self):
        self.assertTrue(self.required(DEBUG="false", SF_USE_DB_STORAGE="true"))

    def test_not_required_in_debug(self):
        self.assertFalse(self.required(DEBUG="true"))

    def test_not_required_with_header_auth(self):
        self.assertFalse(self.required(DEBUG="false", SF_USE_DB_STORAGE="true", REMOTE_USER_HEADER_AUTH="true"))

    def test_environment_overrides_the_default(self):
        self.assertFalse(self.required(DEBUG="false", SF_USE_DB_STORAGE="true", WAGTAIL_2FA_REQUIRED="false"))


class ImageLimitTest(SimpleTestCase):
    def test_pixel_count_is_capped(self):
        values, _ = run_settings(["WAGTAILIMAGES_MAX_IMAGE_PIXELS"], DEBUG="true")

        self.assertEqual(values["WAGTAILIMAGES_MAX_IMAGE_PIXELS"], 40_000_000)


class CspEnforceDefaultTest(SimpleTestCase):
    names = ["CSP_ENFORCE", "SECURE_CSP", "SECURE_CSP_REPORT_ONLY"]

    def test_enforced_by_default_outside_debug(self):
        values, _ = run_settings(self.names, DEBUG="false", HOST_PROTO="http", SF_USE_DB_STORAGE="true")

        self.assertTrue(values["CSP_ENFORCE"])
        self.assertEqual(values["SECURE_CSP"]["report-uri"], ["/csp-report"])
        self.assertIsNone(values["SECURE_CSP_REPORT_ONLY"])

    def test_report_only_by_default_in_debug(self):
        values, _ = run_settings(self.names, DEBUG="true")

        self.assertFalse(values["CSP_ENFORCE"])
        self.assertIsNone(values["SECURE_CSP"])
        self.assertEqual(values["SECURE_CSP_REPORT_ONLY"]["report-uri"], ["/csp-report"])

    def test_environment_overrides_the_default(self):
        values, _ = run_settings(self.names, DEBUG="true", CSP_ENFORCE="true")

        self.assertTrue(values["CSP_ENFORCE"])
