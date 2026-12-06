"""Простой webhook-получатель для Alertmanager: печатает оповещения в лог."""
import json
import logging
from http.server import BaseHTTPRequestHandler, HTTPServer

from common import setup_logging

setup_logging()
logger = logging.getLogger("alert-receiver")


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        for alert in body.get("alerts", []):
            logger.warning(
                "ALERT [%s] %s: %s (instance=%s)",
                alert.get("status", "").upper(),
                alert.get("labels", {}).get("alertname"),
                alert.get("annotations", {}).get("summary"),
                alert.get("labels", {}).get("instance"),
            )
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    logger.info("Alert receiver listening on :5001")
    HTTPServer(("0.0.0.0", 5001), Handler).serve_forever()
