"""終業の数の数え方（2026-12-02 に固定。以後の報告の行数はこのスクリプトの出力だけを使う）。

数える範囲（1つだけ）:
  git で追跡している .py のうち、次を除いたもの。tools/ は含める。
    - venv/ ・ tests/ ・ パスに /tests/ を含むもの ・ ファイル名が test_*.py のもの
  行数は、各ファイルの内容（git の blob）を改行で区切った数（空行・コメントも含む＝`wc -l` と同じ数え方）。
  作業ツリーではなく指定したコミットの中身を数えるので、未 commit の変更・無視されたファイル・手元の一時ファイルは入らない。

使い方:
  python tools/count_close.py                      # HEAD
  python tools/count_close.py --rev 920e5cf8e1     # コミットを指定
  python tools/count_close.py --date 2026-11-28     # その日の 00:00 JST より前の最後のコミット
  python tools/count_close.py --rev A --rev B       # 複数を並べる
出力: コミット・Python（本番側）の行数・ファイル数・テストの行数・ファイル数（参考）。
"""
import re
import subprocess
import sys

REPO = __file__.replace("\\", "/").rsplit("/tools/", 1)[0]


def git(*args: str) -> bytes:
    return subprocess.run(["git", "-C", REPO, *args], capture_output=True, check=True).stdout


def is_excluded_venv(path: str) -> bool:
    return path.startswith("venv/") or "/venv/" in path


def is_test(path: str) -> bool:
    return path.startswith("tests/") or "/tests/" in path or re.search(r"(^|/)test_[^/]*\.py$", path) is not None


def count(rev: str) -> dict:
    sha = git("rev-parse", rev).decode().strip()
    paths = [p for p in git("ls-tree", "-r", "--name-only", "-z", sha).decode("utf-8").split("\0") if p.endswith(".py")]
    prod = [p for p in paths if not is_excluded_venv(p) and not is_test(p)]
    tests = [p for p in paths if not is_excluded_venv(p) and is_test(p)]

    def lines(ps):
        # 1回の cat-file --batch で読む
        proc = subprocess.run(["git", "-C", REPO, "cat-file", "--batch"], input="".join(f"{sha}:{p}\n" for p in ps).encode("utf-8"),
                              capture_output=True, check=True)
        data, i, total = proc.stdout, 0, 0
        for _ in ps:
            j = data.index(b"\n", i)
            header = data[i:j].split()
            size = int(header[2])
            body = data[j + 1:j + 1 + size]
            total += len(body.splitlines())
            i = j + 1 + size + 1
        return total

    return {"rev": sha[:10], "prod_lines": lines(prod), "prod_files": len(prod), "test_lines": lines(tests), "test_files": len(tests)}


def rev_at(date: str) -> str:
    out = git("rev-list", "-1", f"--before={date} 00:00 +0900", "HEAD").decode().strip()
    if not out:
        raise SystemExit(f"{date} より前のコミットが無い")
    return out


def main(argv):
    revs = []
    i = 0
    while i < len(argv):
        if argv[i] == "--rev":
            revs.append(argv[i + 1]); i += 2
        elif argv[i] == "--date":
            revs.append(rev_at(argv[i + 1])); i += 2
        else:
            raise SystemExit(__doc__)
    for r in revs or ["HEAD"]:
        c = count(r)
        print(f"{c['rev']}  Python {c['prod_lines']:,}行・{c['prod_files']}ファイル（tests・venv 除く、tools 含む）／テスト {c['test_lines']:,}行・{c['test_files']}ファイル")


if __name__ == "__main__":
    main(sys.argv[1:])
