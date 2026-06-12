# 演示用 mock 供应商接收端，配合 demo.sh 使用。
#   /ok    -> 200
#   /flaky -> 前两次 503，之后 200（演示重试）
#   /bad   -> 400（演示永久失败 -> 死信）
from http.server import BaseHTTPRequestHandler, HTTPServer
import sys

flaky_count = 0
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 9099


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        global flaky_count
        self.rfile.read(int(self.headers.get('Content-Length', 0)))
        if self.path == '/ok':
            code = 200
        elif self.path == '/flaky':
            flaky_count += 1
            code = 503 if flaky_count <= 2 else 200
        elif self.path == '/bad':
            code = 400
        else:
            code = 404
        self.send_response(code)
        self.end_headers()

    def log_message(self, fmt, *args):
        print(f"[receiver] {self.command} {self.path} -> {args[1]}", flush=True)


if __name__ == '__main__':
    HTTPServer(('127.0.0.1', PORT), Handler).serve_forever()
