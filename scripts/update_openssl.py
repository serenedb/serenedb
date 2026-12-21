#!/usr/bin/env python3
import argparse
import collections
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCE = os.path.join(ROOT, "third_party/openssl")
DEST = os.path.join(ROOT, "third_party/openssl-cmake")
STAMP = os.path.join(DEST, "generated_from")
OPTIONS = ("no-zlib", "no-ktls")
ARCHIVES = ("libcrypto.a", "libssl.a", "providers/libcommon.a", "providers/libdefault.a", "providers/liblegacy.a")
LEFT_OUT = re.compile(r"^(crypto/engine/|crypto/srp/|crypto/bn/bn_srp\.c$|ssl/tls_srp\.c$)")
ADDED = {"providers/legacyprov.c"}

Platform = collections.namedtuple("Platform", "directory target options cmake_variables follows_configure")
PLATFORMS = (
    Platform("linux_x86_64", "linux-x86_64-clang", (), {"ARCH_AMD64"}, True),
    Platform("linux_aarch64", "linux-aarch64", (), {"ARCH_AARCH64"}, True),
    Platform("darwin_x86_64", "darwin64-x86_64", ("no-asm",), {"ARCH_AMD64", "APPLE"}, True),
    Platform("darwin_aarch64", "darwin64-arm64", ("no-asm",), {"ARCH_AARCH64", "APPLE"}, True),
    Platform("linux_ppc64le", "linux-ppc64le", (), {"ARCH_PPC64LE"}, False),
    Platform("linux_s390x", "linux64-s390x", (), {"ARCH_S390X"}, False),
    Platform("linux_riscv64", "linux64-riscv64", (), {"ARCH_RISCV64"}, False),
    Platform("linux_loongarch64", "linux64-loongarch64", (), {"ARCH_LOONGARCH64"}, False),
    Platform("generic", "linux-x86_64-clang", ("no-asm",), {"ARCH_AMD64", "OPENSSL_NO_ASM"}, True),
)


def run(command, cwd, env):
    result = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"{' '.join(command)} failed:\n{result.stdout}{result.stderr}")


def make(tree, env, *targets):
    run(["make", "-s", *targets], tree, env)


def install(source, destination):
    with open(source, "rb") as f:
        content = f.read()
    if os.path.exists(destination):
        with open(destination, "rb") as f:
            if f.read() == content:
                return
    os.makedirs(os.path.dirname(destination), exist_ok=True)
    with open(destination, "wb") as f:
        f.write(content)


def install_asm(tree, env):
    generated = os.path.join(tree, "generated-asm")
    run([os.path.join(DEST, "asm/generate_asm.sh"), tree, generated], tree, env)
    destination = os.path.join(DEST, "asm/crypto")
    wanted = set()
    for directory, _, files in os.walk(generated):
        for name in files:
            rel = os.path.relpath(os.path.join(directory, name), generated)
            wanted.add(rel)
            install(os.path.join(directory, name), os.path.join(DEST, "asm", rel))
    for directory, _, files in os.walk(destination):
        for name in files:
            path = os.path.join(directory, name)
            if os.path.relpath(path, os.path.join(DEST, "asm")) not in wanted:
                os.remove(path)


def copy_common(tree, env):
    pairs = []
    for path in subprocess.run(["git", "ls-files", "common"], cwd=DEST, check=True, capture_output=True,
                               text=True).stdout.split():
        rel = path.removeprefix("common/")
        if rel.startswith("include/prov/"):
            generated = "providers/common/" + rel
        elif rel.startswith("providers/"):
            generated = "providers/common/der/" + rel.removeprefix("providers/")
        elif rel == "params_idx.c":
            generated = "crypto/params_idx.c"
        else:
            generated = rel
        pairs.append((generated, path))
    make(tree, env, "build_generated", *(generated for generated, _ in pairs))
    for generated, path in pairs:
        install(os.path.join(tree, generated), os.path.join(DEST, path))


def configure_sources(tree):
    with open(os.path.join(tree, "Makefile")) as f:
        lines = f.read().replace("\\\n", " ").splitlines()
    rules = {}
    for line in lines:
        m = re.match(r"^([^\s:#=]+):\s*(.*)$", line)
        if m and m.group(1) not in rules:
            rules[m.group(1)] = m.group(2).split()
    sources = set()
    for archive in ARCHIVES:
        for obj in rules.get(archive, ()):
            if obj.endswith(".o"):
                source = rules[obj][0]
                sources.add("asm/" + source if source.endswith((".s", ".S")) else source)
    return {source for source in sources if not LEFT_OUT.match(source)} | ADDED


def cmake_commands(text):
    commands, depth, quoted, start, name, i = [], 0, False, 0, "", 0
    while i < len(text):
        c = text[i]
        if quoted:
            quoted = c != '"' if c != "\\" else quoted
            i += 2 if c == "\\" else 1
            continue
        if c == "#":
            i = text.index("\n", i)
            continue
        if c == '"' and depth:
            quoted = True
        elif depth == 0:
            m = re.match(r"(\w+)\s*\(", text[i:])
            if m and (i == 0 or text[i - 1].isspace()):
                name, start, depth = m.group(1).lower(), i + m.end(), 1
                i += m.end()
                continue
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                commands.append((name, re.sub(r"#[^\n]*", "", text[start:i])))
        i += 1
    return commands


def cmake_sources(variables):
    def holds(expression):
        expression = re.sub(r'(\w+)\s+MATCHES\s+"[^"]*"', "False", expression)
        expression = re.sub(r'(\w+)\s+STREQUAL\s+"[^"]*"', "False", expression)
        expression = re.sub(r"\b(NOT|AND|OR)\b", lambda m: m.group(1).lower(), expression)
        return eval(re.sub(r"\b[A-Z_][A-Z0-9_]*\b", lambda m: repr(m.group(0) in variables), expression))

    with open(os.path.join(DEST, "CMakeLists.txt")) as f:
        commands = cmake_commands(f.read())
    lists, stack, active = {"CRYPTO_SRC": [], "SSL_SRC": []}, [], True
    for name, args in commands:
        if name == "if":
            taken = active and holds(args)
            stack.append((active, taken))
            active = taken
        elif name == "elseif":
            outer, taken = stack[-1]
            active = outer and not taken and holds(args)
            stack[-1] = (outer, taken or active)
        elif name == "else":
            outer, taken = stack[-1]
            active = outer and not taken
        elif name == "endif":
            active = stack.pop()[0]
        elif active and name == "set":
            tokens = shlex.split(args, posix=False)
            if tokens[0] in lists:
                values = tokens[1:]
                if values and values[0] == "${" + tokens[0] + "}":
                    values = values[1:]
                else:
                    lists[tokens[0]] = []
                lists[tokens[0]] += values
    sources = set()
    for value in lists["CRYPTO_SRC"] + lists["SSL_SRC"]:
        value = value.replace("${OPENSSL_SOURCE_DIR}/", "").replace("common/providers/", "providers/common/der/")
        sources.add(value.replace("common/params_idx.c", "crypto/params_idx.c"))
    return sources


def source_commit():
    if os.path.exists(os.path.join(SOURCE, ".git")):
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=SOURCE, check=True, capture_output=True,
                              text=True).stdout.strip()
    return subprocess.run(["git", "ls-files", "--stage", "third_party/openssl"], cwd=ROOT, check=True,
                          capture_output=True, text=True).stdout.split()[1]


def check():
    generated = "nothing"
    if os.path.exists(STAMP):
        with open(STAMP) as f:
            generated = f.read().strip()
    commit = source_commit()
    if generated == commit:
        return 0
    print(f"third_party/openssl-cmake is generated from {generated}, third_party/openssl is at {commit}: "
          "rerun scripts/update_openssl.py", file=sys.stderr)
    return 1


def main():
    parser = argparse.ArgumentParser(description="Regenerates third_party/openssl-cmake from third_party/openssl")
    parser.add_argument("--check", action="store_true",
                        help="fail if third_party/openssl moved since openssl-cmake was generated")
    if parser.parse_args().check:
        return check()
    for tool in ("clang", "make", "perl", "git"):
        if shutil.which(tool) is None:
            sys.exit(f"missing {tool}")
    commit = source_commit()
    epoch = subprocess.run(["git", "log", "-1", "--format=%ct", "--", "VERSION.dat"], cwd=SOURCE, check=True,
                           capture_output=True, text=True).stdout.strip()
    env = {**os.environ, "CC": "clang", "SOURCE_DATE_EPOCH": epoch}
    missing, extra = {}, {}
    with tempfile.TemporaryDirectory() as tree:
        archive = subprocess.run(["git", "archive", "HEAD"], cwd=SOURCE, check=True, capture_output=True).stdout
        subprocess.run(["tar", "-x", "-C", tree], input=archive, check=True)
        for platform in PLATFORMS:
            run(["./Configure", platform.target, *OPTIONS, *platform.options], tree, env)
            if platform.directory == "linux_x86_64":
                copy_common(tree, env)
            if platform.directory != "generic":
                buildinf = os.path.join(tree, "crypto/buildinf.h")
                if os.path.exists(buildinf):
                    os.remove(buildinf)
                make(tree, env, "crypto/buildinf.h")
                install(buildinf, os.path.join(DEST, platform.directory, "include_private/buildinf.h"))
            theirs, ours = configure_sources(tree), cmake_sources(platform.cmake_variables)
            missing[platform.directory], extra[platform.directory] = theirs - ours, ours - theirs
        install_asm(tree, env)

    reports = [("every platform", set.intersection(*missing.values()), set.intersection(*extra.values()))]
    for platform in PLATFORMS:
        if platform.follows_configure:
            reports.append((platform.directory, missing[platform.directory] - reports[0][1],
                            extra[platform.directory] - reports[0][2]))
    for where, add, remove in reports:
        for source in sorted(add):
            print(f"CMakeLists.txt, {where}: add {source}")
        for source in sorted(remove):
            print(f"CMakeLists.txt, {where}: remove {source}")
    if any(add or remove for _, add, remove in reports):
        return 1
    with open(STAMP, "w") as f:
        f.write(commit + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
