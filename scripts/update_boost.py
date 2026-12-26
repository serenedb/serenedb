#!/usr/bin/env python3
"""Import the boost libraries serenedb can reach into third_party/boost.

The boost headers this repository includes, and the ones those include under
any #if, name the libraries it needs. Each comes whole, a directory and the
headers of its name in boost/, so another header of the same library needs no
new import. Run it
  - after the first #include of a library third_party/boost lacks, to add it;
  - after the last #include of one went, to drop it;
  - with a VERSION, to update boost.
It takes the libraries from the boost release and commits them in the
submodule. Pushing that commit as a fork PR is left to you.
"""
import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FORK = ROOT / "third_party" / "boost"
RELEASES = "https://archives.boost.io/release"
CACHE = Path.home() / ".cache" / "serenedb-boost"
SOURCES = ("*.h", "*.hpp", "*.tpp", "*.inc", "*.c", "*.cc", "*.cpp")
VERSION = re.compile(r'(set\(boost_version ")([\d.]+)("\))')
INCLUDED = re.compile(r'^\s*#\s*include\s*[<"](boost/[^>"]+)', re.M)
BESIDE = re.compile(r'^\s*#\s*include\s*"([^"]+)"', re.M)
NAMED = re.compile(r'[<"](boost/[\w./-]+\.(?:hpp|h|ipp|inl))[>"]')


def git(*args, cwd=FORK):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True,
                          errors="replace").stdout.strip()


def included():
    headers = {}
    for name in git("ls-files", "--", *SOURCES, cwd=ROOT).splitlines():
        path = ROOT / name
        if path.is_file():
            for header in INCLUDED.findall(path.read_text(errors="replace")):
                headers.setdefault(header, name)
    return headers


def reached(headers, release):
    seen, todo = set(), list(headers)
    while todo:
        name = todo.pop()
        path = release / name
        if name in seen or not path.is_file():
            continue
        seen.add(name)
        text = path.read_text(errors="replace")
        todo += INCLUDED.findall(text) + NAMED.findall(text)
        todo += [os.path.normpath(os.path.join(os.path.dirname(name), other)) for other in BESIDE.findall(text)]
    return seen


def library(path):
    return Path(path).parts[1].split(".")[0]


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def download(version, into):
    name = f"boost_{version.replace('.', '_')}"
    url = f"{RELEASES}/{version}/source/{name}.tar.gz"
    with urllib.request.urlopen(f"{url}.json", timeout=60) as f:
        published = json.load(f)
    archive = CACHE / f"{name}.tar.gz"
    if not archive.is_file() or sha256(archive) != published["sha256"]:
        CACHE.mkdir(parents=True, exist_ok=True)
        print(f"downloading {url}")
        part = archive.with_suffix(".part")
        with urllib.request.urlopen(url, timeout=60) as f, open(part, "wb") as out:
            shutil.copyfileobj(f, out, 1 << 20)
        if sha256(part) != published["sha256"]:
            sys.exit(f"{part} does not have the sha256 that {url}.json names")
        part.rename(archive)
    with tarfile.open(archive) as tar:
        tar.extractall(into, (m for m in tar if m.name.startswith((f"{name}/boost/", f"{name}/LICENSE_1_0.txt"))),
                       filter="data")
    return into / name, f"{name}.tar.gz from {url.rsplit('/', 1)[0]}/ (sha256 {published['sha256']}, " \
                        f"boost commit {published['commit']})"


def files(top):
    return {Path(directory, name).relative_to(top)
            for directory, _, names in os.walk(top / "boost", followlinks=True) for name in names}


def install(content, path):
    if not path.is_file() or path.read_bytes() != content:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def replace(release, libraries, version):
    wanted = {name for name in files(release) if library(name) in libraries}
    for name in files(FORK) - wanted:
        (FORK / name).unlink()
    for name in {*wanted, Path("LICENSE_1_0.txt")}:
        install((release / name).read_bytes(), FORK / name)
    cmake = FORK / "CMakeLists.txt"
    install(VERSION.sub(rf"\g<1>{version}\g<3>", cmake.read_text()).encode(), cmake)


def libraries_at_head():
    return {library(f"boost/{name}") for name in git("ls-tree", "--name-only", "HEAD:boost").splitlines()}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("version", nargs="?", metavar="VERSION",
                        help="a boost release, such as 1.92.0; the one third_party/boost has by default")
    parser.add_argument("--from", dest="source", type=Path, metavar="DIR",
                        help="take boost from here instead of its release: an unpacked one, or a checkout of "
                             "boostorg/boost after ./b2 headers")
    args = parser.parse_args()
    if not (FORK / ".git").exists():
        sys.exit("third_party/boost is not checked out: git submodule update --init --depth 1 third_party/boost")
    if git("status", "--porcelain"):
        sys.exit("third_party/boost has uncommitted changes")
    version = args.version or VERSION.search((FORK / "CMakeLists.txt").read_text())[2]

    with tempfile.TemporaryDirectory() as work:
        release, origin = (args.source, f"{args.source.resolve().name}") if args.source else \
            download(version, Path(work))
        headers = included()
        absent = [f"boost {version} has no {header}, which {name} includes"
                  for header, name in headers.items() if not (release / header).is_file()]
        if absent:
            sys.exit("\n".join(absent))
        libraries = {library(header) for header in reached(headers, release)}
        available = {library(Path("boost") / entry.name) for entry in (release / "boost").iterdir()}
        before = libraries_at_head()
        replace(release, libraries, version)

    git("add", "-A", "boost", "LICENSE_1_0.txt", "CMakeLists.txt")
    if not git("diff", "--cached", "--name-only"):
        print(f"third_party/boost has what serenedb reaches of boost {version}: {len(libraries)} libraries")
        return
    direct = " ".join(sorted({library(header) for header in headers}))
    git("commit", "-q", "-m", f"chore(import): the libraries of boost {version} that serenedb reaches", "-m",
        f"{len(libraries)} of the {len(available)} directories and single headers in boost/ of {origin}: the ones "
        "serenedb includes, and the ones those include under any #if. serenedb's scripts/update_boost.py makes "
        "this commit.", "-m", f"Included: {direct}", "-m", f"Reached: {' '.join(sorted(libraries))}")
    for what, names in ("added", libraries - before), ("dropped", before - libraries):
        if names:
            print(f"{what}: {' '.join(sorted(names))}")
    print(f"committed {git('rev-parse', '--short', 'HEAD')} in third_party/boost: {len(libraries)} libraries of "
          f"boost {version}")


if __name__ == "__main__":
    main()
