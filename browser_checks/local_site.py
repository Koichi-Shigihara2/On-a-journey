"""browser_checks の手元の配信。本番（GitHub Pages）と同じく `/On-a-journey/…` でも docs/ の中身を返す。

画面は `/On-a-journey/…` の絶対パスでも読み込むため、docs/ を根にするだけの `python -m http.server` では
本番では起きない 404 が出て、ページのエラーとして数えられる。根（`/…`）でもそのまま返す。

使い方（各検査が子プロセスで起動する）: python local_site.py <port> <docs_dir>
"""
import functools
import sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

BASE = "/On-a-journey"


class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def translate_path(self, path):
        if path.startswith(BASE + "/"):
            path = path[len(BASE):]
        return super().translate_path(path)


if __name__ == "__main__":
    port, docs = int(sys.argv[1]), sys.argv[2]
    ThreadingHTTPServer(("", port), functools.partial(Handler, directory=docs)).serve_forever()
