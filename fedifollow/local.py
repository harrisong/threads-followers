"""Operator-only transport for a generated node before public HTTPS is available."""

import json
import subprocess
from urllib.parse import urlparse

import httpx


class ContainerTransport(httpx.BaseTransport):
    def __init__(self, node):
        if not node.get("compose_file") or not node.get("service"):
            raise ValueError("Container API access requires a generated local node")
        self.node = node

    def handle_request(self, request):
        if str(request.url.copy_with(path="/", query=None)).rstrip("/") != self.node["url"]:
            raise httpx.ConnectError("Request does not belong to this node", request=request)
        path = request.url.raw_path.decode("ascii")
        config = [
            f"url = {json.dumps('http://127.0.0.1:3000' + path)}",
            f"request = {json.dumps(request.method)}",
            f"header = {json.dumps('Host: ' + urlparse(self.node['url']).netloc)}",
            'header = "X-Forwarded-Proto: https"',
        ]
        config += [
            f"header = {json.dumps(name + ': ' + value)}"
            for name, value in request.headers.items()
            if name.lower() not in ("host", "x-forwarded-proto")
        ]
        if request.content:
            config.append(f"data-binary = {json.dumps(request.content.decode('utf-8'))}")
        # Secrets travel through stdin, never shell commands, argv, or temporary files.
        try:
            result = subprocess.run(
                [
                    "docker",
                    "compose",
                    "-f",
                    self.node["compose_file"],
                    "exec",
                    "-T",
                    self.node["service"],
                    "curl",
                    "--silent",
                    "--show-error",
                    "--include",
                    "--max-time",
                    "30",
                    "--config",
                    "-",
                ],
                input=("\n".join(config) + "\n").encode(),
                capture_output=True,
                check=False,
                timeout=40,
            )
        except (OSError, subprocess.TimeoutExpired):
            raise httpx.ConnectError("Container API connection failed", request=request) from None
        if result.returncode:
            raise httpx.ConnectError("Container API connection failed", request=request)
        remaining = result.stdout
        try:
            while True:
                head, body = remaining.split(b"\r\n\r\n", 1)
                lines = head.split(b"\r\n")
                status = int(lines[0].split()[1])
                if status >= 200:
                    break
                remaining = body
            headers = [tuple(line.split(b":", 1)) for line in lines[1:] if b":" in line]
            headers = [(name, value.strip()) for name, value in headers]
        except (ValueError, IndexError):
            raise httpx.RemoteProtocolError(
                "Invalid container API response", request=request
            ) from None
        return httpx.Response(status, headers=headers, stream=httpx.ByteStream(body))
