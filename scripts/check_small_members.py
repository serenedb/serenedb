"""The flags, enums and 32-bit members of a class are declared beside each other, in an order that leaves no holes:
between two members of 8 bytes a bool costs 8 bytes itself. The state of an aggregate that has a STATE_TYPE keeps the
order that it describes."""
import functools
import itertools
import re
import subprocess
from typing import NamedTuple

from sources import NOT_NEWLINE, ROOT

SIZES = {"bool": 1, "char": 1, "unsigned char": 1, "int8_t": 1, "uint8_t": 1, "int16_t": 2, "uint16_t": 2,
         "int": 4, "unsigned": 4, "unsigned int": 4, "int32_t": 4, "uint32_t": 4, "float": 4}
ACCESSES = ("public", "protected", "private")
DEFINITION = (r"(using +)?(enum( class| struct)?|class|struct) +[A-Za-z_]\w*( *: *[a-z0-9_:]+)?"
              r"|using +\w+ *= *[^;]+;")
DEPENDENT = re.compile(r"\b(?:typename|decltype|conditional_t)\b")
OPENING = re.compile(r"[;({]")
BRACKET = re.compile(r"[(){}]")
OTHER_BRANCH = re.compile(r"^[ \t]*#[ \t]*(?:else|elif)\b.*?(?=^[ \t]*#[ \t]*endif\b)", re.M | re.S)
DIRECTIVE = re.compile(r"^[ \t]*#(?:[^\n]*\\\n)*[^\n]*", re.M)
CLASS_HEAD = re.compile(r"\b(class|struct|union)\b(?!.*\benum\b)[^=]*$", re.S)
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
MAY_BE_EMPTY_OR_PADDED = re.compile(r"\b(?:no_unique_address|alignas|ABSL_CACHELINE_ALIGNED)\b")


class Member(NamedTuple):
    """size: 0 for a member that isn't small, None where it isn't known. movable: a small member that has no place of
    its own, unlike an atomic or one that a mutex guards."""
    offset: int
    access: str
    name: str
    size: int | None
    align: int
    movable: bool


def definitions(lines):
    """What the names of types stand for: an enum for the type under it, an alias for its target, a class for
    nothing."""
    found = {}
    for line in lines:
        if line.startswith("using"):
            alias = re.match(r"using +(\w+) *= *(.*);", line, re.S)
            if not alias or alias[2].rsplit("::", 1)[-1] == alias[1]:
                continue
            name, kind = alias.groups()
        else:
            enum, name, kind = re.match(r"(enum)?.*? +(\w+)(?: *: *(\S+))?$", line).groups()
            kind = (kind or "int") if enum else ""
        found.setdefault(name, set()).add(kind)
    return found


@functools.cache
def all_definitions():
    return definitions(subprocess.run(["git", "grep", "--untracked", "-hoE", DEFINITION, "--", "server", "iresearch"],
                                      cwd=ROOT, capture_output=True, text=True).stdout.splitlines())


def sizes_of(kind, own, depth=0):
    """The sizes that a type may have, several where its name means different things: 0 stands for more than 4 bytes."""
    kind = kind.removeprefix("std::")
    if kind in SIZES:
        return {SIZES[kind]}
    if depth > 4 or DEPENDENT.search(kind):
        return {0, 1}
    *scope, name = kind.rsplit("::", 1)
    if scope or name not in own:
        own = all_definitions()
    return set().union(*(sizes_of(meant, own, depth + 1) if meant else {0} for meant in own.get(name, [""])))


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
            declarations.append((begin, text[:ACCESS.match(text).end()] if ACCESS.match(text) else ""))
            begin = at
    if kind in ("class", "struct"):
        yield kind, declarations


def data_members(kind, declarations, own):
    """The members that take part in the layout."""
    access = "public" if kind == "struct" else "private"
    for begin, text in declarations:
        access = label[1] if (label := ACCESS.match(text)) else access
        kept = ANNOTATION.sub(spaces, text)
        declared = re.split(r"[={]", kept, maxsplit=1)[0].rstrip()
        plain = without_arguments(declared).strip()
        if not plain or "(" in plain or NOT_A_MEMBER.match(plain):
            if re.search(r"\}\s*\w+\s*$", kept) or re.search(r"\(\s*\*", plain):
                yield Member(begin, access, "", 0, 8, False)
            continue
        wrapped, member = WRAPPED.search(declared), MEMBER.match(plain)
        name = re.search(r"\w*$", declared)[0] if wrapped or not member else member["name"]
        sizes, count, movable = {0}, "1", False
        if MAY_BE_EMPTY_OR_PADDED.search(text):
            sizes = {0, 1}
        elif wrapped:
            sizes = sizes_of(wrapped["type"] or wrapped["atomic"], own)
            count = {"array": wrapped["count"], "optional": "2"}.get(wrapped["wrapper"], "1")
        elif member and "<" not in declared and not re.search(r"[*&]", member["rest"]):
            sizes = sizes_of(re.sub(r"\s+", " ", member["type"]), own)
            count = "" if member["bits"] else member["count"] or "1"
            movable = 0 not in sizes and member["count"] is None and "_GUARDED_BY" not in text
        align = max(sizes)
        size = 0 if align == 0 else align * int(count) if len(sizes) == 1 and count.isdigit() else None
        yield Member(begin + declared.rfind(name), access, name, size, align or 8, movable)


def aligned(size, align):
    return -(-size // align) * align


def end(members):
    at = 0
    for member in members:
        at = aligned(at, member.align) + member.size
    return at


def smallest(members):
    """How many bytes less the class takes with its movable members beside each other by their size, and that order. A
    member of any other type counts as aligned to 8 bytes."""
    if any(member.size is None for member in members):
        return 0, []
    order = [sorted((member for member in members if member.movable and member.access == access),
                    key=lambda member: -member.size) for access in ACCESSES]
    align = max((member.align for member in members), default=1)
    groups = [list(group) for small, group in itertools.groupby(members, lambda member: member.size > 0) if small]
    kept = [[member for member in group if not member.movable] for group in groups]
    now, least = (sum(aligned(end(group), align) for group in groups) for groups in (groups, kept + order))
    return now - least, order


def apart(members):
    """The movable members that have none beside them, although the class has more with the same access."""
    members = [member for member in members if member.movable or member.size == 0]
    small = {i for i, member in enumerate(members) if member.movable}
    for access in ACCESSES:
        group = [i for i in sorted(small) if members[i].access == access]
        alone = [i for i in group if i - 1 not in small and i + 1 not in small]
        if len(group) > 1:
            for i in alone[1:] if len(alone) > 1 and alone[0] == group[0] else alone:
                yield members[i], [members[other].name for other in group if other != i]


def check(source):
    if not re.search(r"\b(?:class|struct)\b", source.code):
        return
    code = DIRECTIVE.sub(spaces, OTHER_BRANCH.sub(spaces, source.code))
    pairs = closings(code)
    if pairs is None:
        return
    own = definitions(found[0] for found in re.finditer(DEFINITION, code))
    for kind, declarations in classes(code, pairs, 0, len(code)):
        if any("using STATE_TYPE" in text for _, text in declarations):
            continue
        members = list(data_members(kind, declarations, own))
        saved, order = smallest(members)
        if saved > 0:
            names = "; ".join(", ".join(member.name for member in group) for group in order if group)
            yield source.line(min(member.offset for member in itertools.chain(*order))), (
                f"the class takes up to {saved} bytes less with its small members beside each other in this order: "
                f"{names}")
            continue
        for member, others in apart(members):
            yield source.line(member.offset), (f"{member.name} stands apart from the other small members of its class: "
                                               f"declare it beside {', '.join(others[:5])}")
