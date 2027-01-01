import glob
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "scripts"))


def from_root(*parts):
    return os.path.join(ROOT, *parts)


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
