"""The flags, enums and 32-bit members of a class are declared in an order that takes the fewest bytes: between two
members of 8 bytes a bool costs 8 bytes itself. Classes whose order can have another meaning are left alone: a plain
struct, whose values are given, compared and stored by position, a class with a <=>, an aggregate's state that a
STATE_TYPE describes, and a class with an atomic, a lock or an aligned member, where it can matter to the threads. So
are members beside one whose size the text doesn't tell."""
import functools
import itertools
import os
import re
import subprocess
from typing import NamedTuple

from sources import NOT_NEWLINE, ROOT, Source

SIZES = {"bool": 1, "char": 1, "unsigned char": 1, "int8_t": 1, "uint8_t": 1, "int16_t": 2, "uint16_t": 2,
         "int": 4, "unsigned": 4, "unsigned int": 4, "int32_t": 4, "uint32_t": 4, "float": 4}
ACCESSES = ("public", "protected", "private")
DEFINITION = (r"(using +)?(enum( class| struct)?|class|struct) +[A-Za-z_]\w*( *: *[a-z0-9_:]+)?( *;)?"
              r"|using +\w+ *= *[^;]+;")
DEPENDENT = re.compile(r"\b(?:typename|decltype|conditional_t)\b")
EIGHT_BYTES = re.compile(r"(?:std::)?(?:u?int64_t|size_t|ptrdiff_t)|double|basic_string(?:_view)?"
                         r"|(?:absl|boost|asio_ns|re2|simdjson)::.*|std::"
                         r"(?!(?:pair|tuple|variant|array|optional|atomic\w*|byte|errc|memory_order|\w+_ordering|monostate)\b).*",
                         re.S)
KEEPS_ITS_ORDER = re.compile(r"\batomic|[Mm]utex\b|\balignas\b|\bABSL_CACHELINE_ALIGNED\b|<=>|\busing STATE_TYPE\b")
OPENING = re.compile(r"[;({]")
BRACKET = re.compile(r"[(){}]")
OTHER_BRANCH = re.compile(r"^[ \t]*#[ \t]*(?:else|elif)\b.*?(?=^[ \t]*#[ \t]*endif\b)", re.M | re.S)
DIRECTIVE = re.compile(r"^[ \t]*#(?:[^\n]*\\\n)*[^\n]*", re.M)
CLASS_HEAD = re.compile(r"\b(class|struct|union)\b(?!.*\benum\b)\s*(?:[A-Z][A-Z0-9_]+\s+)*(?P<name>\w*)(?P<bases>[^=]*)$", re.S)
ACCESS = re.compile(r"\s*(?:(?:public|protected|private)\s*:\s*)*(public|protected|private)\s*:(?!:)")
ANNOTATION = re.compile(r"\b(?:alignas|decltype|[A-Z][A-Z0-9_]+)\s*\([^()]*\)|\[\[.*?\]\]"
                        r"|\b(?:public|protected|private)\s*:", re.S)
TEMPLATE_ARGUMENTS = re.compile(r"<[^<>]*>")
NOT_A_MEMBER = re.compile(r"(?:using|typedef|friend|static|constexpr|inline|template|enum|class|struct|union|namespace|"
                          r"extern|return)\b|.*\boperator\b", re.S)
WRAPPED = re.compile(r"\bstd::(?:(?P<wrapper>array|atomic|optional)<\s*(?P<type>[\w:]+)\s*(?:,\s*(?P<count>[^<>]*))?>"
                     r"|atomic_(?P<atomic>\w+))\s*\w+$")
MEMBER = re.compile(r"(?:(?:mutable|const|volatile)\s+)*(?P<type>unsigned\s+(?:char|int)|[\w:]+)(?P<rest>.*?)"
                    r"(?P<name>\w+)(?P<bits>\s*:\s*\w+)?(?:\s*\[(?P<count>[^\]]*)\])?$", re.S)


class Class(NamedTuple):
    name: str
    kind: str
    derived: bool
    constructed: bool
    declarations: list


class Layout(NamedTuple):
    """size: 0 for a type of 8 bytes or more that is aligned to 8, None where the text doesn't tell it. movable: no
    class."""
    size: int | None
    align: int = 8
    movable: bool = False


class Member(NamedTuple):
    """movable: a flag, an enum or an integer of at most 32 bits."""
    offset: int
    access: str
    name: str
    size: int | None
    align: int
    movable: bool


LARGE, UNKNOWN = Layout(0), Layout(None)


def without_arguments(text):
    while (shorter := TEMPLATE_ARGUMENTS.sub("", text)) != text:
        text = shorter
    return text


def definitions(lines):
    """What the names of types stand for: an enum for the type under it, an alias for its target, a class for
    nothing."""
    found = {}
    for line in lines:
        if line.startswith("using"):
            alias = re.match(r"using +(\w+) *= *(.*);", line, re.S)
            if not alias or alias[2].rsplit("::", 1)[-1] == alias[1]:
                continue
            name, kind = alias[1], without_arguments(alias[2])
        elif line.startswith("enum") or not line.endswith(";"):
            enum, name, kind = re.match(r"(enum)?.*? +(\w+)(?: *: *([\w:]+))?[ ;]*$", line).groups()
            kind = (kind or "int") if enum else ""
        else:
            continue
        found.setdefault(name, set()).add(kind)
    return found


@functools.cache
def all_definitions():
    """The same for the names of all files, and the files that define the classes."""
    found = [line.split(":", 1) for line in subprocess.run(
        ["git", "grep", "--untracked", "-oE", DEFINITION, "--", "server", "iresearch"],
        cwd=ROOT, capture_output=True, text=True).stdout.splitlines()]
    files = {}
    for path, text in found:
        if text.startswith(("class", "struct")) and not text.endswith(";"):
            files.setdefault(text.split()[1], {})[path] = None
    return definitions(text for _, text in found), files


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


def classes(code, pairs, start, end, head=None):
    """The classes between two offsets, which may be a class themselves; a declaration is (offset, text)."""
    declarations = []
    constructed = False
    begin = at = start
    while found := OPENING.search(code, at, end):
        text = code[begin:found.start()]
        if found[0] == "(":
            at = pairs[found.start()] + 1
            continue
        if head and head["name"]:
            constructed |= bool(re.search(rf"(?<![~\w]){head['name']} *\((?! *\*)", ANNOTATION.sub("", text)))
        if found[0] == ";":
            declarations.append((begin, text))
            begin = at = found.end()
            continue
        close = pairs[found.start()]
        at = close + 1
        plain = without_arguments(ANNOTATION.sub("", text))
        if re.search(r"\bnamespace\b|\bextern\b", plain) and "(" not in plain:
            yield from classes(code, pairs, found.end(), close)
            begin = at
        elif (nested := CLASS_HEAD.search(plain)) and "(" not in plain:
            yield from classes(code, pairs, found.end(), close, nested)
        elif not re.match(r"\s*[;,{=:]", code[at:at + 200]):
            declarations.append((begin, text[:ACCESS.match(text).end()] if ACCESS.match(text) else ""))
            begin = at
    if head and head[1] != "union":
        yield Class(head["name"], head[1], ":" in head["bases"].replace("::", ""), constructed, declarations)


def parsed(source):
    """The definitions and the classes of a file."""
    code = DIRECTIVE.sub(spaces, OTHER_BRANCH.sub(spaces, source.code))
    pairs = closings(code)
    return (definitions(found[0] for found in re.finditer(DEFINITION, code)),
            [] if pairs is None else list(classes(code, pairs, 0, len(code))))


@functools.cache
def parsed_file(path):
    with open(os.path.join(ROOT, path), encoding="utf-8", errors="replace") as file:
        return parsed(Source(path, file.read()))


def layout_of_class(one, scope, depth):
    if any("virtual" in text for _, text in one.declarations):
        return LARGE
    members = []
    for member in data_members(one, scope, depth + 1):
        if member.size == 0:
            return LARGE
        members.append(member)
    if one.derived or any(member.size is None for member in members):
        return UNKNOWN
    align = max((member.align for member in members), default=1)
    return Layout(max(aligned(end(members), align), 1), align)


def layout_of(kind, scope, depth=0):
    """The layout of the type with this name, first of the file's own ones."""
    size = SIZES.get(kind.removeprefix("std::"))
    if size:
        return Layout(size, size, True)
    if EIGHT_BYTES.fullmatch(kind):
        return LARGE
    if depth > 4 or DEPENDENT.search(kind):
        return UNKNOWN
    name = kind.rsplit("::", 1)[-1]
    everywhere, files = all_definitions()
    is_own = kind == name and name in scope[0]
    meanings = (scope[0] if is_own else everywhere).get(name, ())
    layouts = {layout_of(meant, scope, depth + 1) for meant in meanings if meant}
    if "" in meanings:
        paths = files.get(name, ())
        scopes = [scope] if is_own else [parsed_file(path) for path in paths] if len(paths) <= 8 else []
        layouts |= {layout_of_class(one, other, depth) for other in scopes for one in other[1] if one.name == name}
    return layouts.pop() if len(layouts) == 1 else UNKNOWN


def data_members(one, scope, depth=0):
    """The members that take part in the layout."""
    access = "public" if one.kind == "struct" else "private"
    for begin, text in one.declarations:
        access = label[1] if (label := ACCESS.match(text)) else access
        kept = ANNOTATION.sub(spaces, text)
        declared = re.split(r"[={]", kept, maxsplit=1)[0].rstrip()
        plain = without_arguments(declared).strip()
        if not plain or "(" in plain or NOT_A_MEMBER.match(plain):
            if re.search(r"\}\s*\w+\s*$", kept) or re.search(r"\(\s*\*", plain):
                yield Member(begin, access, "", *LARGE)
            continue
        wrapped, member = WRAPPED.search(declared), MEMBER.match(plain)
        name = re.search(r"\w*$", declared)[0] if wrapped or not member else member["name"]
        layout, count = LARGE, "1"
        if "no_unique_address" in text:
            layout = UNKNOWN
        elif wrapped:
            layout = layout_of(wrapped["type"] or wrapped["atomic"], scope, depth)
            if wrapped["wrapper"] == "optional" and layout.size:
                layout = layout._replace(size=aligned(layout.size + 1, layout.align))
            count = wrapped["count"] or "1"
        elif member and not re.search(r"[*&]", member["rest"]):
            layout = layout_of(re.sub(r"\s+", " ", member["type"]), scope, depth)
            count = "" if member["bits"] else member["count"] or "1"
        if layout.size and count != "1":
            layout = layout._replace(size=layout.size * int(count) if count.isdigit() else None)
        yield Member(begin + declared.rfind(name), access, name, layout.size, layout.align,
                     layout.movable and not wrapped and count == "1")


def aligned(size, align):
    return -(-size // align) * align


def end(members):
    at = 0
    for member in members:
        at = aligned(at, member.align) + member.size
    return at


def smallest(members, derived):
    """How many bytes less the class takes with its movable members beside each other by their size, and that order.
    Members beside one of an unknown size stay, and so do the first ones of a derived class, which may stand in the
    room that its base leaves."""
    align = max((member.align for member in members), default=1)
    groups = [list(group) for small, group in itertools.groupby(members, lambda member: member.size != 0) if small]
    if derived and groups and groups[0][0] is members[0]:
        del groups[0]
    groups = [group for group in groups if all(member.size for member in group)]
    if not groups:
        return 0, []
    order = [sorted((member for group in groups for member in group if member.movable and member.access == access),
                    key=lambda member: -member.size) for access in ACCESSES]
    kept = [[member for member in group if not member.movable] for group in groups]
    now, least = (sum(aligned(end(group), align) for group in groups) for groups in (groups, kept + order))
    return now - least, order


def check(source):
    if not re.search(r"\b(?:class|struct)\b", source.code):
        return
    scope = parsed(source)
    for one in scope[1]:
        members = list(data_members(one, scope))
        is_plain = not one.derived and not one.constructed and all(member.access == "public" for member in members)
        if is_plain or any(KEEPS_ITS_ORDER.search(text) for _, text in one.declarations):
            continue
        saved, order = smallest(members, one.derived)
        if saved > 0:
            names = "; ".join(", ".join(member.name for member in group) for group in order if group)
            yield source.line(min(member.offset for member in itertools.chain(*order))), (
                f"the class takes {saved} bytes less with its small members beside each other in this order: {names}")
