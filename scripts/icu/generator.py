import glob
import hashlib
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def from_root(*parts):
    return os.path.join(ROOT, *parts)


def path_from_root(path):
    return os.path.relpath(os.path.abspath(path), ROOT).replace(os.sep, "/")


ZSTD = from_root("third_party", "zstd")
ICU_CMAKE = from_root("third_party", "icu-cmake")


def output(*parts):
    return os.path.join(ICU_CMAKE, "iresearch", "utils", "icu", *parts)


def zstd(*args):
    lib = os.path.join(ZSTD, "lib")
    with open(os.path.join(lib, "zstd.h"), encoding="utf-8") as handle:
        header = handle.read()
    version = ".".join(re.search(r"#define ZSTD_VERSION_%s\s+(\d+)" % part, header).group(1)
                       for part in ("MAJOR", "MINOR", "RELEASE"))
    binary = os.path.join(os.path.expanduser("~"), ".cache", "serenedb-zstd", version, "zstd")
    if not os.path.exists(binary):
        os.makedirs(os.path.dirname(binary), exist_ok=True)
        sources = sorted(glob.glob(os.path.join(ZSTD, "programs", "*.c")))
        for directory in ("common", "compress", "decompress", "dictBuilder"):
            sources += sorted(glob.glob(os.path.join(lib, directory, "*.[cS]")))
        subprocess.run([os.environ.get("CC", "cc"), "-O2", "-w", "-pthread", "-DZSTD_MULTITHREAD", "-I" + lib,
                        "-I" + os.path.join(lib, "common"), *sources, "-o", binary + ".tmp"], check=True)
        os.rename(binary + ".tmp", binary)
    result = subprocess.run([binary, *args], capture_output=True, text=True)
    if result.returncode != 0:
        raise SystemExit("zstd %s: %s" % (" ".join(args), result.stderr.strip()))


def compress(data, *options):
    with tempfile.TemporaryDirectory() as directory:
        path = os.path.join(directory, "data")
        with open(path, "wb") as handle:
            handle.write(data)
        zstd("-q", "-f", *options, path, "-o", path + ".zst")
        with open(path + ".zst", "rb") as handle:
            return handle.read()


class Stamp:
    def __init__(self, generator, sources, outputs, versions=()):
        self.generator = path_from_root(generator)
        name = os.path.splitext(os.path.basename(generator))[0]
        self.path = os.path.join(ICU_CMAKE, "stamps", name + ".sha256")
        self.files = [self.generator, *(path_from_root(path) for path in (*sources, *outputs))]
        self.versions = ["%s=%s" % version for version in versions]

    def lines(self):
        lines = list(self.versions)
        for path in self.files:
            with open(from_root(path), "rb") as handle:
                lines.append("%s  %s" % (hashlib.sha256(handle.read()).hexdigest(), path))
        return lines

    def write(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        with open(self.path, "w", encoding="utf-8") as handle:
            handle.write("\n".join(self.lines()) + "\n")

    def check(self):
        recorded = []
        if os.path.exists(self.path):
            with open(self.path, encoding="utf-8") as handle:
                recorded = handle.read().splitlines()
        current = self.lines()
        for line in current:
            if line not in recorded:
                sys.stderr.write("%s: %s is not what %s records\n" % (self.generator, line.split()[-1],
                                                                     path_from_root(self.path)))
        return 0 if current == recorded else 1
