import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "check_sources.py"
sys.path[:0] = [str(SCRIPT.parent)]

import sources  # noqa: E402

BORDER = "/" * 80
LICENSE = f"{BORDER}\n/// DISCLAIMER\n///\n/// Copyright 2026 Somebody\n{BORDER}\n"
DIRECTIVE = "control substitution on\n"


@pytest.fixture()
def check(tmp_path):
    def run(path, text, *args, **env):
        file = tmp_path / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, newline="")
        done = subprocess.run([sys.executable, str(SCRIPT), *args, path], cwd=tmp_path, env={**os.environ, **env},
                              capture_output=True, text=True)
        assert (done.returncode != 0) == bool(done.stderr), done.stderr
        return done.stderr, file.read_text()

    return run


@pytest.mark.parametrize("name, path, text, fixed", [
    ("check-llm-symbols", "docs/a.md", "a \u2014 b \u2265 c\u00a0d\n", "a -- b >= c d\n"),
    ("fix-enum-trailing-comma", "server/a.cpp", "enum class A : int { X, Y };\n", "enum class A : int { X, Y, };\n"),
    ("fix-lambda-empty-parens", "server/a.cpp", "auto f = [&]() { return 1'000; };\nauto g = []() {};\n",
     "auto f = [&] { return 1'000; };\nauto g = [] {};\n"),
    ("fix-template-typename", "server/a.cpp", "template <class T, class... U>\nenum class E { X, };\n",
     "template <typename T, typename... U>\nenum class E { X, };\n"),
    ("fix-namespace-format", "server/a.cpp",
     "namespace a {\n\nnamespace b {\nint x;\n}  // namespace b\n\n}  // namespace a\n",
     "namespace a {\nnamespace b {\n\nint x;\n\n}  // namespace b\n}  // namespace a\n"),
    ("check-substitution-directive", "tests/sqllogic/a.test", "query I\nSELECT ${x}\n----\n" + DIRECTIVE,
     DIRECTIVE + "\nquery I\nSELECT ${x}\n----\n"),
    *(("check-substitution-directive", "tests/sqllogic/a.test", f"query I\nSELECT {use}\n----\n",
       DIRECTIVE + f"\nquery I\nSELECT {use}\n----\n") for use in ("${x}", "${__TEST_DIR__}", "${x:-1}")),
])
def test_a_fixer_rewrites_the_file(check, name, path, text, fixed):
    found, written = check(path, text, "--only", name)
    assert f"[{name}]" in found
    assert written == fixed
    assert check(path, fixed, "--only", name) == ("", fixed)


@pytest.mark.parametrize("name, path, text, line, words", [
    ("check-disclaimer", "server/a.cpp", "int x;\n", None, "missing license block"),
    ("check-disclaimer", "server/a.hpp", LICENSE + "#pragma once\n", 6, "#pragma once"),
    ("check-disclaimer", "server/a.hpp", f"{BORDER}\n/// DISCLAIMER\n", 2, "closing border"),
    *(("check-banned-calls", "iresearch/a.cpp", f"int x = 1'000;\n{code}\n", 2, instead) for code, instead in [
        ("std::ranges::sort(v);", "absl::c_sort"), ("std::unordered_map<int, int> m;", "FlatHashMap"),
        ("absl::flat_hash_set<int> s;", "FlatHashSet"), ("#include <unordered_set>", "utils/containers"),
        ("#include <absl/container/node_hash_map.h>", "utils/containers"), ('snprintf(b, 1, "");', "absl::SNPrintF"),
        ('std::format("");', "absl::StrFormat"), ('std::println("");', "absl::StrFormat"),
        ("std::stoi(s);", "from_chars"), ("strtoull(s, e, 10);", "from_chars"), ("atoi(s);", "from_chars"),
        ("std::from_chars(a, b, x);", "fast_float"), ("sscanf(s, f);", "from_chars")]),
    ("check-server-file-checks", "server/a.cpp", "\nPrivilegeTarget::Role(\n  RoleCapability::ReadServerFiles)\n", 2,
     "CheckFileAccess"),
    ("check-library-includes", "iresearch/a.cpp", '#include "server/a.hpp"\n', 1, "belongs to the server"),
    ("check-library-includes", "tests/iresearch/a.cpp", '\n#include "tests/server/a.hpp"\n', 2, "belongs to the server"),
    ("check-no-anon-namespace-in-headers", "server/a.hpp", "int x;\nnamespace {\n}\n", 2, "anonymous namespace"),
    ("check-no-raw-throw", "server/a.cpp", 'namespace sdb {\nthrow std::runtime_error{"x"};\n', 2, "THROW_SQL_ERROR"),
    ("check-no-raw-throw", "server/a.cpp", "namespace sdb {\nthrow\n  std::exception{};\n", 2, "THROW_SQL_ERROR"),
    *(("check-small-members", "server/a.hpp", f"struct A {{\n  bool a;\n  void* p;\n  {member};\n}};\n", 4,
       "declare it beside a") for member in [
           "bool b", "bool b = false", "const bool b{true}", "mutable uint32_t b : 3", "duckdb::LogicalTypeId b",
           "float b = f(1, {2})"]),
    ("check-small-members", "server/a.cpp",
     "namespace a {\ntemplate<typename T>\nclass alignas(8) A final : public B<T, 1> {\n public:\n"
     "  A(int x) : _x{x}, _p{&x} { if (x) { return; } }\n  int F() const { return _x; }\n  bool operator==(const A&) "
     "const = default;\n\n private:\n  int _x = 0;\n  std::function<void(int)> _f;\n  bool _b;\n};\n}\n", 12,
     "beside _x"),
    ("check-small-members", "server/a.hpp",
     "struct A {\n  struct B {\n    bool a;\n    void* p;\n    bool b;\n  } b;\n  bool c;\n};\n", 5, "beside a"),
    ("check-small-members", "server/a.hpp",
     "#if X\nstruct A {\n#else\nstruct A : B {\n#endif\n  bool a;\n  void* p;\n  bool b;\n};\n", 8, "beside a"),
    ("check-snake-case-filenames", "server/icu-casts.cpp", "", None, "not snake_case"),
    ("check-cpp-extensions", "server/a.h", "", None, "use .hpp"),
    ("check-cpp-extensions", "server/a.tpp", "", None, "use .hpp"),
    ("check-no-tmp-in-sqllogic", "tests/sqllogic/a.test_slow", "COPY t\nTO '/tmp/x.csv'\n", 2, "__TEST_DIR__"),
    *(("check-api-keys", "docs/a.txt", f"\nkey = '{key}'\n", 2, kind) for key, kind in [
        ("AKIA" + "A1" * 8, "AWS"), ("ghp_" + "a1" * 18, "GitHub token"), ("github_pat_" + "a" * 82, "fine-grained"),
        ("xoxb-" + "1" * 12, "Slack"), ("sk_live_" + "a" * 24, "Stripe"), ("AIza" + "a" * 35, "Google"),
        ("sk-" + "a" * 40, "OpenAI"), ("hf_" + "a" * 34, "Hugging Face"), ("npm_" + "a" * 36, "npm"),
        ("pypi-AgEIcHlwaS5vcmc" + "a" * 50, "PyPI"), (".".join(["eyJ" + "a" * 12] * 2 + ["b" * 12]), "JWT")]),
])
def test_a_check_names_the_place(check, name, path, text, line, words):
    found, written = check(path, text, "--only", name)
    first = found.splitlines()[0]
    assert first.startswith(f"{path}:{line}: " if line else f"{path}: ") and first.endswith(f"[{name}]")
    assert words in first
    assert written == text


@pytest.mark.parametrize("path, text", [
    ("server/a.hpp", LICENSE + "\n#pragma once\n\n// std::stoi(s) throw X{}\nauto s = R\"(throw std::ranges::sort(v))\";\n"),
    ("server/a.cpp", LICENSE + "\nvoid f() {\n  try {\n  } catch (...) {\n    throw;\n  }\n"
                               "  throw irs::SqlException{1};\n}\n"),
    ("server/a.cpp", LICENSE + "\nint a = 10'000;\nauto f = [&] mutable { return 'x'; };\nenum class E { X, };\n"),
    ("tests/drivers/c/client.h", LICENSE + "\n#pragma once\n\nint x;\n"),
    ("tests/sqllogic/a.test", "query I\nSELECT $${a}$$, $${'a'=1}$$\n----\n"),
    ("tests/sqllogic/a.test", DIRECTIVE + "\nquery I\nSELECT ${x}\n----\n"),
    ("tests/sqllogic/a.test", "# ${x} in a comment\nquery I\nSELECT '/tmpfoo'\n----\n1\n"),
    ("docs/a.txt", "a task-with-a-long-name-that-is-no-key\nsk-short\n"),
    *(("server/a.hpp", LICENSE + f"\n#pragma once\n\nstruct A {{\n{members}}};\n") for members in [
        "  bool a;\n  uint32_t b;\n  void* p;\n",
        "  void* p;\n  bool a;\n  void* q;\n",
        "  bool a;\n  absl::Mutex m;\n  bool b ABSL_GUARDED_BY(m);\n",
        "  bool a;\n  void* p;\n  static constexpr bool kB = true;\n  std::optional<bool> c;\n  bool F();\n",
        "  bool a;\n  void F(bool b) {\n    bool c = b;\n    void* p = &c;\n    bool d = p;\n  }\n  bool e;\n",
        "  bool a;\n  char b[8];\n  bool* c;\n  union {\n    bool d;\n    void* e;\n    float f;\n  } g;\n",
        "};\n\nbool a;\nvoid* b;\nbool c;\n\nstruct B {\n",
    ]),
])
def test_clean_files_pass_and_stay_as_they_are(check, path, text):
    assert check(path, text) == ("", text)


def test_one_run_finds_everything_in_a_file(check):
    found, written = check("server/a.hpp", "namespace {\ntemplate <class T>\nint x = std::stoi(s);\n}  // namespace\n")
    assert [line.rsplit("[", 1)[1] for line in found.splitlines()] == [
        "fix-template-typename]", "fix-namespace-format]", "check-disclaimer]", "check-banned-calls]",
        "check-no-anon-namespace-in-headers]"]
    assert "a.hpp:4: use fast_float::from_chars" in found
    assert written == "namespace {\n\ntemplate <typename T>\nint x = std::stoi(s);\n\n}  // namespace\n"


def test_small_members_that_a_change_does_not_add_stay(check, tmp_path):
    def git(*args):
        subprocess.run(["git", "-c", "user.name=a", "-c", "user.email=a@b", *args], cwd=tmp_path, check=True,
                       capture_output=True)

    only = ("--only", "check-small-members")
    old = "struct A {\n" + "".join(f"  bool a{i};\n  void* p{i};\n" for i in range(9)) + "};\n"
    git("init", "-q")
    (tmp_path / "server").mkdir()
    (tmp_path / "server/a.hpp").write_text(old)
    git("add", ".")
    git("commit", "-q", "-m", "a")
    assert check("server/a.hpp", old, *only)[0] == ""
    added = check("server/a.hpp", old.replace("};", "  bool b;\n};"), *only)[0]
    assert [line.split(" ")[1] for line in added.splitlines()] == ["b"]
    first = check("server/a.hpp", old.replace("{\n", "{\n  bool c;\n  void* q;\n", 1), *only)[0]
    assert [line.split(" ")[1] for line in first.splitlines()] == ["c"]
    git("mv", "server/a.hpp", "server/b.hpp")
    assert check("server/b.hpp", old, *only)[0] == ""


def test_skip_and_a_wrong_name(check):
    assert check("server/a-b.h", "", SKIP="check-disclaimer,check-cpp-extensions,check-snake-case-filenames")[0] == ""
    assert "no check nothing" in check("server/a.cpp", "", "--only", "nothing")[0]


def test_literals_and_comments_are_blanked_in_place():
    text = ("a = 1'000'000 + 'x' + L'\\''; // it's\n"
            'b = "\\"/*"; /* "\n */ c = R"x(")")x" + 0xFF\'FF;\n'
            "#error don't\nd;")
    code = sources.blanked(text)
    assert [len(line) for line in code.split("\n")] == [len(line) for line in text.split("\n")]
    assert code.split() == ["a", "=", "1'000'000", "+", "xxx", "+", "Lxxxx;", "b", "=", "xxxxxx;", "c", "=",
                            "xxxxxxxxxx", "+", "0xFF'FF;", "#error", "don't", "d;"]
