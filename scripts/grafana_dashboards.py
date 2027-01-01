#!/usr/bin/env python3
"""Send telemetry/dashboard*.json to Grafana, over the copies already there.

    python3 scripts/grafana_dashboards.py            # all three
    python3 scripts/grafana_dashboards.py --check    # sends nothing: says what it would do

GRAFANA_URL (https://<stack>.grafana.net) and GRAFANA_TOKEN (a service account token, role Editor)
come from the environment, or from ~/.config/zebridge/grafana.env (KEY=value lines, mode 0600).
The files are in Grafana's classic format: the JSON Model editor of Grafana 13 shows the v2 one
(apiVersion, metadata, spec) and refuses them pasted, this API converts them.
A dashboard keeps its folder and the data source selected in it. An edit made in Grafana is
replaced; its version history keeps it.
"""
import json
import os
import pathlib
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
CONF = pathlib.Path.home() / ".config/zebridge/grafana.env"


def settings():
    found = {}
    if CONF.exists():
        found = dict(l.strip().split("=", 1) for l in CONF.read_text().splitlines() if "=" in l and not l.startswith("#"))
    url, token = (os.environ.get(k) or found.get(k, "") for k in ("GRAFANA_URL", "GRAFANA_TOKEN"))
    if not url or not token:
        sys.exit(f"GRAFANA_URL and GRAFANA_TOKEN are needed, in the environment or in {CONF}")
    host = urllib.parse.urlparse(url)
    if host.scheme != "https" and host.hostname not in ("127.0.0.1", "localhost"):
        sys.exit("GRAFANA_URL must be https: the token travels with each request")
    return url.rstrip("/"), token


def main():
    check = sys.argv[1:] == ["--check"]
    if sys.argv[1:] and not check:
        sys.exit(__doc__)
    url, token = settings()

    def call(path, body=None):
        req = urllib.request.Request(url + path, None if body is None else json.dumps(body).encode(),
                                     {"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 404 and body is None:
                return None
            sys.exit(f"{path}: HTTP {e.code} {e.read(300).decode(errors='replace')}")
        except urllib.error.URLError as e:
            sys.exit(f"{url}: {e.reason}")

    # A wrong URL must not read as "no such dashboard": this answers only to a valid token.
    if call("/api/search?limit=1") is None:
        sys.exit(f"{url} is not a Grafana")
    for path in sorted((ROOT / "telemetry").glob("dashboard*.json")):
        new = json.loads(path.read_text())
        live = call(f"/api/dashboards/uid/{new['uid']}")
        body = {"dashboard": new, "overwrite": True, "message": f"telemetry/{path.name}"}
        if live:
            body["folderUid"] = live["meta"].get("folderUid", "")
            chosen = {v["name"]: v["current"] for v in live["dashboard"].get("templating", {}).get("list", []) if v.get("current")}
            for v in new.get("templating", {}).get("list", []):
                if v["name"] in chosen:
                    v["current"] = chosen[v["name"]]
        what = "updated" if live else "created"
        if check:
            print(f"{path.name}: would be {what}: {new['title']}")
        else:
            print(f"{path.name}: {what}: {url}{call('/api/dashboards/db', body)['url']}")


main()
