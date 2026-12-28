import argparse
import os


def codegen_args(description, extra=None):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--root", required=True, help="the repository root, which holds iresearch/")
    parser.add_argument("--out", required=True, help="the build directory, under which the outputs keep their paths")
    if extra:
        extra(parser)
    args = parser.parse_args()
    args.root = os.path.abspath(args.root)
    args.out = os.path.abspath(args.out)
    return args


def write_if_changed(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if os.path.exists(path):
        with open(path, encoding="utf8", newline="") as f:
            if f.read() == content:
                return False
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf8", newline="\n") as f:
        f.write(content)
    os.replace(tmp, path)
    return True
