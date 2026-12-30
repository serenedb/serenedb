"""The flags, enums and 32-bit members of a class are declared beside each other: between two members of 8 bytes a bool
costs 8 bytes itself. The state of an aggregate that has a STATE_TYPE keeps the order that it describes."""
import functools
import re
import subprocess

from sources import NOT_NEWLINE, ROOT

SMALL = re.compile(r"(?:std::)?(?:bool|char|float|int|unsigned|u?int(?:8|16|32)_t)|unsigned (?:char|int)")
WIDE_ENUM = re.compile(r"(?:std::)?(?:u?int64_t|size_t|ptrdiff_t)")
OPENING = re.compile(r"[;({]")
BRACKET = re.compile(r"[(){}]")
OTHER_BRANCH = re.compile(r"^[ \t]*#[ \t]*(?:else|elif)\b.*?(?=^[ \t]*#[ \t]*endif\b)", re.M | re.S)
DIRECTIVE = re.compile(r"^[ \t]*#(?:[^\n]*\\\n)*[^\n]*", re.M)
CLASS_HEAD = re.compile(r"\b(class|struct|union)\b(?!.*\benum\b)[^=]*$", re.S)
ACCESS = re.compile(r"\b(public|protected|private)\s*:(?!:)")
ANNOTATION = re.compile(r"\b(?:alignas|decltype|[A-Z][A-Z0-9_]+)\s*\([^()]*\)|\[\[.*?\]\]"
                        r"|\b(?:public|protected|private)\s*:", re.S)
TEMPLATE_ARGUMENTS = re.compile(r"<[^<>]*>")
NOT_A_MEMBER = re.compile(r"(?:using|typedef|friend|static|constexpr|inline|template|enum|class|struct|union|namespace|"
                          r"extern|return)\b|.*\boperator\b", re.S)
WRAPPED = re.compile(r"\b(?:std::(?:array|atomic|optional)<\s*([\w:]+)\s*(?:,[^<>]*)?>|std::atomic_(\w+)"
                     r"|Need<[^<>,]*,\s*([\w:]+)\s*>)\s*\w+$")
MEMBER = re.compile(r"(?:(?:mutable|const|volatile)\s+)*(?P<type>[\w:]+)(?P<rest>.*?)(?P<name>\w+)"
                    r"(?:\s*:\s*\w+|(?P<array>\s*\[[^\]]*\]))?$", re.S)


@functools.cache
def small_names():
    """The enums that take at most 4 bytes and the aliases of small types: names that always mean one, and names that
    mean something else in other places."""
    found = subprocess.run(
        ["git", "grep", "--untracked", "-hoE",
         r"(enum( class| struct)?|class|struct) +[A-Za-z_]\w*( *: *[a-z0-9_:]+)?|using +\w+ *= *[^;]+;",
         "--", "server", "iresearch"], cwd=ROOT, capture_output=True, text=True).stdout
    small, others = set(), set()
    for line in found.splitlines():
        if alias := re.match(r"using +(\w+) *= *(.*);", line):
            (small if SMALL.fullmatch(alias[2]) else others).add(alias[1])
            continue
        declared = re.match(r"(enum)?.*? +(\w+)(?: *: *(\S+))?$", line)
        is_small = declared[1] and not WIDE_ENUM.fullmatch(declared[3] or "")
        (small if is_small else others).add(declared[2])
    return small - others, small & others


def spaces(match):
    return NOT_NEWLINE.sub(" ", match[0])


def closings(code):
    """The offset of the closing bracket of every opening one, or None where they don't match."""
    pairs, opened = {}, []
    for bracket in BRACKET.finditer(code):
        if bracket[0] in "({":
            opened.append(bracket)
        elif not opened or opened[-1][0] + bracket[0] not in ("()", "{}"):
            return None
        else:
            pairs[opened.pop().start()] = bracket.start()
    return None if opened else pairs


def without_arguments(text):
    while (shorter := TEMPLATE_ARGUMENTS.sub("", text)) != text:
        text = shorter
    return text


def classes(code, pairs, start, end, kind=None):
    """The classes between two offsets, which may be a class themselves: (kind, list of declarations (offset, text))."""
    declarations = []
    begin = at = start
    while found := OPENING.search(code, at, end):
        text = code[begin:found.start()]
        if found[0] == "(":
            at = pairs[found.start()] + 1
            continue
        if found[0] == ";":
            declarations.append((begin, text))
            begin = at = found.end()
            continue
        close = pairs[found.start()]
        at = close + 1
        head = without_arguments(ANNOTATION.sub("", text))
        if re.search(r"\bnamespace\b|\bextern\b", head) and "(" not in head:
            yield from classes(code, pairs, found.end(), close)
            begin = at
        elif (nested := CLASS_HEAD.search(head)) and "(" not in head:
            yield from classes(code, pairs, found.end(), close, nested[1])
        elif not re.match(r"\s*[;,{=:]", code[at:at + 200]):
            begin = at
    if kind in ("class", "struct"):
        yield kind, declarations


def is_small(kind):
    """Whether a type takes at most 4 bytes, or None where its name means different things."""
    names, ambiguous = small_names()
    name = kind.rsplit("::", 1)[-1]
    return None if name in ambiguous else SMALL.fullmatch(kind) is not None or name in names


def data_members(kind, declarations):
    """The members that take part in the layout: (offset of the name, access where it is small, name), without the
    ones that may fill a gap: arrays, atomics, optionals and utils::Need of a small type, and types of an ambiguous
    name."""
    access = "public" if kind == "struct" else "private"
    for begin, text in declarations:
        access = (ACCESS.findall(text) or [access])[-1]
        kept = ANNOTATION.sub(spaces, text)
        declared = re.split(r"[={]", kept, maxsplit=1)[0].rstrip()
        plain = without_arguments(declared).strip()
        if not plain or "(" in plain or NOT_A_MEMBER.match(plain):
            if re.search(r"\}\s*\w+\s*$", kept) or re.search(r"\(\s*\*", plain):
                yield begin, None, ""
            continue
        if (wrapped := WRAPPED.search(declared)) and is_small(next(filter(None, wrapped.groups()))) is not False:
            continue
        member = MEMBER.match(plain)
        if not member or "<" in declared or re.search(r"[*&]", member["rest"]):
            yield begin, None, ""
            continue
        small = is_small(member["type"])
        if small is None or small and member["array"]:
            continue
        yield (begin + declared.rfind(member["name"]), access if small and "_GUARDED_BY" not in text else None,
               member["name"])


def check(source):
    if not re.search(r"\b(?:class|struct)\b", source.code):
        return
    code = DIRECTIVE.sub(spaces, OTHER_BRANCH.sub(spaces, source.code))
    pairs = closings(code)
    if pairs is None:
        return
    for kind, declarations in classes(code, pairs, 0, len(code)):
        if any("using STATE_TYPE" in text for _, text in declarations):
            continue
        members = list(data_members(kind, declarations))
        small = {i for i, (_, access, _) in enumerate(members) if access}
        for access in ("public", "protected", "private"):
            group = [i for i in sorted(small) if members[i][1] == access]
            apart = [i for i in group if i - 1 not in small and i + 1 not in small]
            if len(group) < 2:
                continue
            for i in apart[1:] if len(apart) > 1 and apart[0] == group[0] else apart:
                offset, _, name = members[i]
                others = ", ".join([members[other][2] for other in group if other != i][:5])
                yield source.line(offset), (f"{name} stands apart from the other small members of its class: "
                                            f"declare it beside {others}")
