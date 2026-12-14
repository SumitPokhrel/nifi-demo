"""NiFi REST access from WSL through Windows' loopback interface."""

import json
import re
import subprocess
from pathlib import Path
from urllib.parse import urlencode
from uuid import uuid4

NIFI_URL = "https://localhost:8443"
WINDOWS_CURL = "/mnt/c/Windows/System32/curl.exe"
NIFI_LOG_DIR = Path("/mnt/c/nifi-2.13.0/logs")


class NiFi:
    def __init__(self):
        self.client_id = str(uuid4())
        self.token = ""
        self.password = ""
        logs = sorted(NIFI_LOG_DIR.glob("nifi-app*.log"), key=lambda path: path.stat().st_mtime, reverse=True)
        for log in logs:
            text = log.read_text(encoding="utf-8", errors="replace")
            usernames = re.findall(r"Generated Username \[([^\]\r\n]+)\]", text)
            passwords = re.findall(r"Generated Password \[([^\]\r\n]+)\]", text)
            if usernames and passwords:
                self.password = passwords[-1]
                self.token = self.request(
                    "POST", "/access/token", urlencode({"username": usernames[-1], "password": self.password}),
                    content_type="application/x-www-form-urlencoded",
                )
                break
        else:
            raise RuntimeError("The generated NiFi sign-in details were not found in the Windows application logs.")

    def revision(self, version=0):
        return {"clientId": self.client_id, "version": version}

    def request(self, method, path, body=None, content_type="application/json"):
        config = []
        if self.token:
            config.append("header = " + json.dumps(f"Authorization: Bearer {self.token}"))
        if body is not None:
            if not isinstance(body, str):
                body = json.dumps(body, ensure_ascii=False)
            config.extend([
                "header = " + json.dumps(f"Content-Type: {content_type}"),
                "data-binary = " + json.dumps(body, ensure_ascii=False),
            ])
        result = subprocess.run(
            [
                WINDOWS_CURL, "--disable", "--config", "-", "--noproxy", "*",
                "--insecure", "--silent", "--show-error", "--max-time", "35",
                "--request", method, "--write-out", "\n%{http_code}", f"{NIFI_URL}/nifi-api{path}",
            ],
            input="\n".join(config) + "\n", capture_output=True, text=True, encoding="utf-8",
            check=False,
        )
        if result.returncode:
            raise RuntimeError(f"Windows curl could not reach NiFi: {result.stderr.strip()}")
        output, status = result.stdout.rsplit("\n", 1)
        if not status.startswith("2"):
            if path == "/access/token":
                raise RuntimeError(f"NiFi sign-in with the generated log credentials returned HTTP {status}.")
            for secret in (self.password, self.token):
                if secret:
                    output = output.replace(secret, "[redacted]")
            raise RuntimeError(f"NiFi {method} {path} returned HTTP {status}: {output[:900]}")
        if path == "/access/token":
            return output.strip()
        return json.loads(output) if output.strip() else None
