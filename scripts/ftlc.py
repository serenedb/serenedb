#!/usr/bin/env python3
"""Compile serenedb with ftlc, for the edit-and-test loop only: CI and releases stay on clang.

  scripts/ftlc.py setup             build the patched ftlc and configure build_ftlc
  scripts/ftlc.py check [FILE...]   compile errors of these files, or of the files changed against main
  scripts/ftlc.py build             the whole server: build_ftlc/bin/serenedb

EXPERIMENT. ftlc has no linker: every build compiles the program from all of its sources.
"""

import argparse
import concurrent.futures
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BUILD = ROOT / "build_ftlc"
WORK = BUILD / "ftlc"
COMPAT = ROOT / "cmake/ftlc"
OVERLAY = WORK / "overlay"
SOURCE = ROOT / "third_party/ftlc"
FTLC = WORK / "bin/ftlc"

OVERLAY_ROOTS = (
    "third_party/abseil-cpp",
    "third_party/boost",
    "third_party/croaring/include",
    "third_party/s2geometry/src",
    "third_party/simdutf/include",
    "third_party/yaclib/include",
)
OWN_LIBRARY = re.compile(r"third_party/llvm-project/")
UNSUPPORTED = re.compile(r"iresearch/spatial/modules/boost/")
TWO_ARGUMENTS = {"-o", "-MF", "-MT", "-MQ", "-mllvm"}
DROPPED = (
    "-O",
    "-W",
    "--warning-suppression-mappings",
    "-MD",
    "-MMD",
    "-Q",
    "-c",
    "-faddrsig",
    "-falign-",
    "-fcolor-diagnostics",
    "-fcoverage-compilation-dir",
    "-fdebug-",
    "-ffile-prefix-map",
    "-fmacro-prefix-map",
    "-fno-builtin",
    "-fpch-",
    "-fstrict-vtable-pointers",
    "-fvisibility-global-new-delete",
    "-nostd",
)


def run(command, **kwargs):
    return subprocess.run([str(part) for part in command], check=True, **kwargs)


def relative(path):
    return os.path.relpath(path, ROOT)


def patched_files():
    names = set()
    for patch in sorted((COMPAT / "patches").glob("*.patch")):
        names.update(re.findall(r"^\+\+\+ b/(\S+)", patch.read_text(), re.M))
    return names


def make_overlay():
    """A tree of links to the third-party headers, with the files ftlc needs changed as patched copies."""
    stamp = OVERLAY / "stamp"
    patches = sorted((COMPAT / "patches").glob("*.patch"))
    if stamp.exists() and all(p.stat().st_mtime < stamp.stat().st_mtime for p in patches):
        return
    shutil.rmtree(OVERLAY, ignore_errors=True)
    for root in OVERLAY_ROOTS:
        (OVERLAY / root).parent.mkdir(parents=True, exist_ok=True)
        run(["cp", "-rs", ROOT / root, OVERLAY / root])
    for name in patched_files():
        target = OVERLAY / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.unlink(missing_ok=True)
        shutil.copyfile(ROOT / name, target)
    for patch in patches:
        run(["patch", "-s", "-p1", "-d", OVERLAY, "-i", patch])
    stamp.touch()


def overlaid(path, files):
    name = relative(path)
    if name in files or name.startswith(tuple(root + "/" for root in OVERLAY_ROOTS)) or name in OVERLAY_ROOTS:
        return str(OVERLAY / name)
    return path


def commands():
    entries = json.loads((BUILD / "compile_commands.json").read_text())
    return [entry for entry in entries if not OWN_LIBRARY.search(entry["file"]) and not UNSUPPORTED.search(entry["file"])]


def server_defines(entries):
    for entry in entries:
        if relative(entry["file"]).startswith("server/") and entry["file"].endswith(".cpp"):
            return [arg for arg in shlex.split(entry["command"]) if arg.startswith("-D")]
    raise SystemExit("no server sources in build_ftlc/compile_commands.json")


def convert(entry, files, defines):
    """The clang command as an ftlc command: its own C++ library, no debug or alignment flags."""
    args = shlex.split(entry["command"])[1:]
    result = [
        "-w",
        "-D_REENTRANT",
        "-DBOOST_PFR_USE_LOOPHOLE=0",
        "-idirafter",
        str(COMPAT / "include"),
        "-include",
        str(COMPAT / "include/ftlc_compat.h"),
    ]
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "-Xclang":
            if args[index + 1] == "-include":
                result += ["-include", args[index + 3]]
                index += 4
            else:
                index += 2
            continue
        if arg in TWO_ARGUMENTS:
            index += 2
            continue
        if arg in ("-I", "-isystem", "-iquote"):
            path = args[index + 1]
            if not OWN_LIBRARY.search(path):
                result += [arg, overlaid(path, files)]
            index += 2
            continue
        if arg.startswith("-I"):
            if not OWN_LIBRARY.search(arg):
                result.append("-I" + overlaid(arg[2:], files))
        elif not arg.startswith(DROPPED) and not arg.startswith("@"):
            result.append(overlaid(arg, files) if arg == entry["file"] else arg)
        index += 1
    if entry["file"].endswith((".cpp", ".cc")):
        result += [define for define in defines if define not in result]
    return result


def build_ftlc():
    """Our ftlc, compiled by the released one, which takes a few seconds."""
    bootstrap = shutil.which("ftlc") or os.path.expanduser("~/.ftlc/bin/ftlc")
    if not os.path.exists(bootstrap):
        raise SystemExit("install ftlc first: curl -fsSL https://ftlc.sh | bash")
    tools, generated = FTLC.parent, WORK / "gen"
    tools.mkdir(parents=True, exist_ok=True)
    generated.mkdir(exist_ok=True)
    flags = ["-std=c++23", "-O3", "-w", "-Isrc", f"-I{generated}"]
    run([bootstrap, *flags, "src/tools/mkembed.cpp", "-o", tools / "mkembed"], cwd=SOURCE)
    run([tools / "mkembed", "src", generated], cwd=SOURCE)
    run([bootstrap, *flags, "src/tools/mkimage.cpp", "-o", tools / "mkimage"], cwd=SOURCE)
    run([tools / "mkimage", generated / "libimage.bin", generated / "libimage_embed.cpp"], cwd=SOURCE)
    run([bootstrap, *flags, "src/unity.cpp", "-static", "-o", FTLC], cwd=SOURCE)


def setup(_):
    run(["git", "submodule", "update", "--init", "--checkout", "third_party/ftlc"], cwd=ROOT)
    build_ftlc()
    run(["cmake", "--preset", "ftlc"], cwd=ROOT)
    generate()
    make_overlay()


def generate():
    """Run the build's source generators, which clang's build would run on the way."""
    outputs = []
    for line in (BUILD / "build.ninja").read_text().splitlines():
        match = re.match(r"build (.*?)(?: \|.*?)?: CUSTOM_COMMAND", line)
        for output in match.group(1).split() if match else ():
            utility = re.search(r"CMakeFiles|llvm-project|(^|/)(edit_cache|rebuild_cache|install|package|test)", output)
            if not utility:
                outputs.append(output)
    run(["xargs", "ninja", "-C", BUILD], input="\n".join(outputs), text=True, stdout=subprocess.DEVNULL)


def changed_files():
    base = run(["git", "merge-base", "HEAD", "origin/main"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    names = run(["git", "diff", "--name-only", base], cwd=ROOT, capture_output=True, text=True).stdout.split()
    return [ROOT / name for name in names]


def check(args):
    make_overlay()
    entries = commands()
    defines, files = server_defines(entries), patched_files()
    wanted = {str(Path(name).resolve()) for name in args.files or changed_files()}
    selected = [entry for entry in entries if entry["file"] in wanted]

    def one(entry):
        command = [FTLC, "--cache=off", "-j1", "-fsyntax-only", *convert(entry, files, defines)]
        return subprocess.run([str(c) for c in command], cwd=entry["directory"], capture_output=True, text=True)

    failed = []
    with concurrent.futures.ThreadPoolExecutor(args.jobs) as pool:
        for entry, result in zip(selected, pool.map(one, selected)):
            if result.returncode:
                failed.append(relative(entry["file"]))
                sys.stderr.write(result.stderr)
    print(f"{len(selected)} files checked, {len(failed)} with errors", *failed, sep="\n  ")
    return 1 if failed else 0


def object_path(entry):
    output = entry.get("output") or re.search(r" -o (\S+)", entry["command"]).group(1)
    return WORK / "objects" / (relative(os.path.join(entry["directory"], output)).replace("/", "%") + ".o")


def build(args):
    make_overlay()
    entries = commands()
    defines, files = server_defines(entries), patched_files()
    inputs = run(["ninja", "-C", BUILD, "-t", "inputs", "bin/serenedb"], capture_output=True, text=True).stdout.split()
    needed = {os.path.normpath(os.path.join(BUILD, name)) for name in inputs if name.endswith(".o")}
    units = [entry for entry in entries if os.path.normpath(os.path.join(BUILD, entry["output"])) in needed]
    units.append(
        {
            "file": str(COMPAT / "compat.c"),
            "directory": str(BUILD),
            "output": "compat.c.o",
            "command": f"cc -c {COMPAT / 'compat.c'}",
        }
    )
    (WORK / "objects").mkdir(parents=True, exist_ok=True)
    environment = dict(os.environ, FTLC_UNCHECKED_OBJECTS="1")
    settings = max(path.stat().st_mtime for path in (BUILD / "compile_commands.json", FTLC, Path(__file__)))

    def one(entry):
        target = object_path(entry)
        if target.exists() and target.stat().st_mtime > max(settings, os.path.getmtime(entry["file"])):
            return
        command = [FTLC, "-c", f"-O{args.optimize}", "-o", target, *convert(entry, files, defines)]
        run(command, cwd=entry["directory"], env=environment)

    with concurrent.futures.ThreadPoolExecutor(args.jobs) as pool:
        list(pool.map(one, units))
    response = WORK / "objects.rsp"
    response.write_text("\n".join(str(object_path(entry)) for entry in units))
    (BUILD / "bin").mkdir(exist_ok=True)
    print(f"{len(units)} files", flush=True)
    command = [FTLC, "-w", "--cache=off", f"-O{args.optimize}", *args.flags, "-o", BUILD / "bin/serenedb", f"@{response}"]
    server = BUILD / "bin/serened"
    server.unlink(missing_ok=True)
    server.symlink_to("serenedb")
    return subprocess.run([str(part) for part in command], cwd=BUILD).returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-j", "--jobs", type=int, default=os.cpu_count())
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("setup").set_defaults(call=setup)
    checking = actions.add_parser("check")
    checking.add_argument("files", nargs="*")
    checking.set_defaults(call=check)
    building = actions.add_parser("build")
    building.add_argument("-O", dest="optimize", default="0")
    building.add_argument("flags", nargs="*", help="more options for ftlc, after --")
    building.set_defaults(call=build)
    args = parser.parse_args()
    return args.call(args)


if __name__ == "__main__":
    sys.exit(main())
