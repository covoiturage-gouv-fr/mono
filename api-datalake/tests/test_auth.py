import time

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from api_datalake.auth import (
    AuthError,
    Caller,
    Issuer,
    TokenVerifier,
    caller_from_claims,
)

DEX = "http://dex.local:5556"
API = "https://api.example"


class _Key:
    def __init__(self, key):
        self.key = key


class _Jwks:
    """Remplace PyJWKClient : sert toujours la même clé publique."""

    def __init__(self, public_key):
        self._key = _Key(public_key)

    def get_signing_key_from_jwt(self, token):
        return self._key


def _keypair():
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return private, private.public_key()


DEX_KEY, DEX_PUB = _keypair()
API_KEY, API_PUB = _keypair()
OTHER_KEY, _ = _keypair()


def verifier():
    return TokenVerifier([
        Issuer(kind="dex", issuer=DEX, audience="pdc", jwks=_Jwks(DEX_PUB)),
        Issuer(kind="api", issuer=API, audience="api-datalake", jwks=_Jwks(API_PUB)),
    ])


def token(key, **claims):
    now = int(time.time())
    payload = {"iat": now, "exp": now + 600, **claims}
    return jwt.encode(payload, key, algorithm="RS256")


# --- caller_from_claims : rôle et périmètre ---


def test_api_registry_user_is_unrestricted():
    c = caller_from_claims("api", {"sub": "1", "name": "registry.admin:0"})
    assert c == Caller(sub="1", role="registry.admin", operator_id=None, territory_id=None)


def test_api_operator_user_is_restricted_to_its_operator():
    c = caller_from_claims("api", {"sub": "2", "name": "operator.user:12"})
    assert c.operator_id == 12
    assert c.territory_id is None


def test_api_territory_user_is_restricted_to_its_territory():
    c = caller_from_claims("api", {"sub": "3", "name": "territory.admin:0", "territory_id": 7})
    assert c.territory_id == 7
    assert c.operator_id is None


@pytest.mark.parametrize("claims", [
    {"name": "territory.admin:0"},                       # territoire sans territory_id
    {"name": "territory.admin:0", "territory_id": 0},
    {"name": "territory.admin:0", "territory_id": "7"},  # pas un entier
    {"name": "operator.admin:0"},                        # opérateur sans operator_id
    {"name": "unknown.role:0"},
])
def test_api_caller_without_scope_is_forbidden(claims):
    with pytest.raises(AuthError) as e:
        caller_from_claims("api", {"sub": "4", **claims})
    assert e.value.status == 403


@pytest.mark.parametrize("name", [None, "", "operator.admin", "operator.admin:x", "a:1:2"])
def test_malformed_subject_is_unauthorized(name):
    with pytest.raises(AuthError) as e:
        caller_from_claims("api", {"sub": "5", "name": name})
    assert e.value.status == 401


def test_dex_accepts_operator_roles_only():
    assert caller_from_claims("dex", {"sub": "s", "name": "operator.application:3"}).operator_id == 3
    with pytest.raises(AuthError) as e:
        caller_from_claims("dex", {"sub": "s", "name": "registry.admin:0"})
    assert e.value.status == 403


def test_dex_ignores_territory_claim():
    # Dex ne porte pas de territory_id : un claim forgé ne doit pas ouvrir un périmètre territoire.
    with pytest.raises(AuthError):
        caller_from_claims("dex", {"sub": "s", "name": "territory.admin:0", "territory_id": 7})


# --- TokenVerifier : signature, émetteur, audience, expiration ---


def test_verifies_api_token():
    t = token(API_KEY, iss=API, aud="api-datalake", sub="1", name="registry.admin:0")
    assert verifier().verify(t).role == "registry.admin"


def test_verifies_dex_token():
    t = token(DEX_KEY, iss=DEX, aud="pdc", sub="s", name="operator.admin:3")
    assert verifier().verify(t).operator_id == 3


@pytest.mark.parametrize("make", [
    lambda: token(OTHER_KEY, iss=API, aud="api-datalake", sub="1", name="registry.admin:0"),
    # clé Dex présentée sous l'émetteur API
    lambda: token(DEX_KEY, iss=API, aud="api-datalake", sub="1", name="registry.admin:0"),
    lambda: token(API_KEY, iss=API, aud="pdc", sub="1", name="registry.admin:0"),
    lambda: token(API_KEY, iss="https://evil", aud="api-datalake", sub="1", name="registry.admin:0"),
    lambda: token(API_KEY, iss=API, aud="api-datalake", sub="1", name="registry.admin:0",
                  exp=int(time.time()) - 60),
    lambda: jwt.encode({"iss": API, "aud": "api-datalake", "name": "registry.admin:0",
                        "exp": int(time.time()) + 60}, "secret", algorithm="HS256"),
    lambda: "not-a-jwt",
])
def test_rejects_invalid_tokens(make):
    with pytest.raises(AuthError) as e:
        verifier().verify(make())
    assert e.value.status == 401


def test_rejects_token_without_expiry():
    t = jwt.encode({"iss": API, "aud": "api-datalake", "sub": "1", "name": "registry.admin:0"},
                   API_KEY, algorithm="RS256")
    with pytest.raises(AuthError):
        verifier().verify(t)


def test_no_configured_issuer_rejects_everything():
    t = token(API_KEY, iss=API, aud="api-datalake", sub="1", name="registry.admin:0")
    with pytest.raises(AuthError) as e:
        TokenVerifier([]).verify(t)
    assert e.value.status == 401


def test_unreachable_jwks_is_unavailable():
    class _Down:
        def get_signing_key_from_jwt(self, token):
            raise jwt.PyJWKClientConnectionError("down")

    v = TokenVerifier([Issuer(kind="api", issuer=API, audience="api-datalake", jwks=_Down())])
    t = token(API_KEY, iss=API, aud="api-datalake", sub="1", name="registry.admin:0")
    with pytest.raises(AuthError) as e:
        v.verify(t)
    assert e.value.status == 503


# --- JwksCache : relecture bornée sur kid inconnu (pas d'appel sortant à volonté) ---


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def _jwks_cache(clock, keys_by_fetch):
    from api_datalake.auth import JwksCache

    calls = []

    def fetch():
        calls.append(clock.now)
        return keys_by_fetch[min(len(calls), len(keys_by_fetch)) - 1]

    return JwksCache(fetch, min_refresh_seconds=60, ttl_seconds=300, clock=clock), calls


def _kid_token(kid):
    return jwt.encode({"exp": int(time.time()) + 60}, API_KEY, algorithm="RS256", headers={"kid": kid})


def test_jwks_cache_serves_known_kid_without_refetch():
    clock = _Clock()
    cache, calls = _jwks_cache(clock, [{"k1": API_PUB}])
    assert cache.get_signing_key_from_jwt(_kid_token("k1")).key is API_PUB
    assert cache.get_signing_key_from_jwt(_kid_token("k1")).key is API_PUB
    assert len(calls) == 1


def test_jwks_cache_refetches_unknown_kid_at_most_once_a_minute():
    clock = _Clock()
    cache, calls = _jwks_cache(clock, [{"k1": API_PUB}, {"k1": API_PUB}, {"k2": API_PUB}])
    cache.get_signing_key_from_jwt(_kid_token("k1"))
    clock.now += 61
    for _ in range(5):
        with pytest.raises(jwt.PyJWKClientError):
            cache.get_signing_key_from_jwt(_kid_token("inconnu"))
    assert len(calls) == 2  # une seule relecture malgré cinq kid inconnus
    clock.now += 61
    assert cache.get_signing_key_from_jwt(_kid_token("k2")).key is API_PUB  # rotation prise en compte
    assert len(calls) == 3


def test_jwks_cache_expires_after_ttl():
    clock = _Clock()
    cache, calls = _jwks_cache(clock, [{"k1": API_PUB}])
    cache.get_signing_key_from_jwt(_kid_token("k1"))
    clock.now += 301
    cache.get_signing_key_from_jwt(_kid_token("k1"))
    assert len(calls) == 2


def test_jwks_cache_rejects_token_without_kid():
    clock = _Clock()
    cache, calls = _jwks_cache(clock, [{"k1": API_PUB}])
    t = jwt.encode({"exp": int(time.time()) + 60}, API_KEY, algorithm="RS256")
    with pytest.raises(jwt.PyJWKClientError):
        cache.get_signing_key_from_jwt(t)
    assert calls == []


def test_duplicate_issuers_are_refused():
    with pytest.raises(ValueError):
        TokenVerifier([
            Issuer(kind="dex", issuer=API, audience="pdc", jwks=_Jwks(DEX_PUB)),
            Issuer(kind="api", issuer=API, audience="api-datalake", jwks=_Jwks(API_PUB)),
        ])
