import json
import os
import subprocess
import time
import urllib.error
import urllib.request


BASE = os.environ.get("MVP_BASE_URL", "http://127.0.0.1:8080")
PROJECT = "linkup-accept"
COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", "compose.yaml", "--env-file", ".env.example"]


def request(method, path, actor=None, body=None):
    headers = {}
    if actor:
        headers["X-Demo-User"] = actor
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=3) as response:
            return response.status, json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            payload = json.loads(raw or b"{}")
        except ValueError:
            payload = {"body": raw.decode(errors="replace")}
        return error.code, payload


def expect(condition, message):
    if not condition:
        raise RuntimeError(message)


def compose(*args):
    subprocess.run(COMPOSE + list(args), check=True, stdout=subprocess.DEVNULL)


def wait_for(predicate, description, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                print(f"PASS: {description}")
                return
        except (OSError, urllib.error.URLError, TimeoutError):
            pass
        time.sleep(0.25)
    raise RuntimeError(f"timed out waiting for {description}")


def status(path, expected):
    code, _ = request("GET", path)
    return code == expected


def main():
    wait_for(lambda: status("/readyz", 200), "backend ready after migrations and seed")
    wait_for(
        lambda: request("GET", "/v1/me/discovery?interest=go&rank=grpc&limit=1", "u1")[1].get("ranking") == "grpc",
        "ranking service accepts RPCs",
    )

    code, page = request("GET", "/v1/me/discovery?interest=go&limit=2&offset=0", "u1")
    expect(code == 200 and [item["id"] for item in page["items"]] == ["u2", "u5"], "first legacy page")
    code, page = request("GET", "/v1/me/discovery?interest=go&limit=2&offset=2", "u1")
    expect(code == 200 and [item["id"] for item in page["items"]] == ["u6"], "second legacy page")
    print("PASS: legacy filtered pagination IDs u2,u5 / u6")

    code, page = request("GET", "/v1/me/discovery?interest=go&rank=grpc&limit=2", "u1")
    expect(code == 200 and page.get("ranking") == "grpc" and [item["id"] for item in page["items"]] == ["u2", "u5"], "remote ranking")
    print("PASS: remote ranking order u2,u5,u6")

    code, first = request("PUT", "/v1/me/likes/u2", "u1")
    expect(code == 200 and first["changed"], "first Like")
    code, repeat = request("PUT", "/v1/me/likes/u2", "u1")
    expect(code == 200 and not repeat["changed"], "idempotent repeated Like")
    code, reciprocal = request("PUT", "/v1/me/likes/u1", "u2")
    expect(code == 200 and reciprocal["matched_now"], "reciprocal Like creates match")
    code, pair = request("GET", "/v1/me/pairs/u2", "u1")
    expect(code == 200 and pair["matched"], "GET reads committed match")
    print("PASS: Like -> repeat -> reciprocal match -> GET pair")

    code, profile = request("GET", "/v1/profiles/u1", "u1")
    expect(code == 200 and profile["version"] == 1, "read initial profile version")
    code, updated = request("PUT", "/v1/profiles/u1", "u1", {
        "expected_version": 1,
        "interests": ["go", "backend", "systems"],
    })
    expect(code == 200 and updated["version"] == 2, "versioned profile edit")
    code, stale = request("PUT", "/v1/profiles/u1", "u1", {
        "expected_version": 1,
        "interests": ["stale"],
    })
    expect(code == 409 and stale.get("code") == "version_conflict", "stale version rejected")

    code, blocked = request("PUT", "/v1/me/blocks/u2", "u1")
    expect(code == 200 and blocked["blocked"] and not blocked["matched"], "Block deactivates match")
    code, page = request("GET", "/v1/me/discovery?interest=go&rank=grpc&limit=10", "u1")
    expect(code == 200 and "u2" not in [item["id"] for item in page["items"]], "blocked candidate excluded after block")
    code, refusal = request("PUT", "/v1/me/likes/u2", "u1")
    expect(code == 409 and refusal.get("code") == "user_blocked", "Like after Block rejected")
    code, pair = request("GET", "/v1/me/pairs/u2", "u1")
    expect(code == 200 and pair["blocked"] and not pair["matched"], "blocked pair persists")
    print("PASS: version conflict, block deactivates match and filters next page")

    compose("stop", "ranker")
    code, fallback = request("GET", "/v1/me/discovery?interest=go&rank=grpc", "u1")
    expect(code == 200 and fallback.get("ranking") == "fallback" and fallback.get("fallback"), "ranking outage fallback")
    compose("start", "ranker")
    wait_for(
        lambda: request("GET", "/v1/me/discovery?interest=go&rank=grpc", "u1")[1].get("ranking") == "grpc",
        "remote ranking recovered",
    )

    compose("stop", "postgres")
    wait_for(lambda: status("/readyz", 503), "database failure removes readiness")
    code, live = request("GET", "/livez")
    expect(code == 200 and live.get("status") == "live", "process remains live while database is down")
    code, unavailable = request("GET", "/v1/me/pairs/u2", "u1")
    expect(code == 503 and unavailable.get("code") == "database_unavailable", "business read reports database unavailable")
    compose("start", "postgres")
    wait_for(lambda: status("/readyz", 200), "database recovery after successful readiness probes")
    code, pair = request("GET", "/v1/me/pairs/u2", "u1")
    expect(code == 200 and pair["blocked"], "same pair state remains after database recovery")
    print("PASS: ranking fallback/recovery and database live/readiness/business recovery")

    compose("up", "-d", "--force-recreate", "app")
    wait_for(lambda: status("/readyz", 200), "backend recreated and ready")
    code, pair = request("GET", "/v1/me/pairs/u2", "u1")
    expect(code == 200 and pair["blocked"], "pair survives backend recreation without reseed")
    code, result = request("PUT", "/v1/me/likes/u2", "u1")
    expect(code == 409 and result.get("code") == "user_blocked", "repeat command preserves blocked outcome")
    print("PASS: persistent PostgreSQL state after backend recreation")


if __name__ == "__main__":
    main()
