"""A new flag, enum or 32-bit member is declared beside the small members its class already has.

Between two members of 8 bytes a bool costs 8 bytes itself. Only members that a change adds are checked: the lines
that differ from HEAD, over which CI stages the change.
"""
import functools
import re
import subprocess

from sources import NOT_NEWLINE, ROOT, changed_lines

SMALL = re.compile(r"(?:std::)?(?:bool|char|float|int|unsigned|u?int(?:8|16|32)_t)|(?:irs::)?doc_id_t|sel_t")
WIDE_ENUM = re.compile(r"(?:std::)?(?:u?int64_t|size_t|ptrdiff_t)")
OPENING = re.compile(r"[;({]")
BRACKET = re.compile(r"[(){}]")
OTHER_BRANCH = re.compile(r"^[ \t]*#[ \t]*(?:else|elif)\b.*?(?=^[ \t]*#[ \t]*endif\b)", re.M | re.S)
DIRECTIVE = re.compile(r"^[ \t]*#(?:[^\n]*\\\n)*[^\n]*", re.M)
CLASS_HEAD = re.compile(r"\b(class|struct|union)\b(?!.*\benum\b)[^=]*$", re.S)
ANNOTATION = re.compile(r"\b(?:alignas|decltype|[A-Z][A-Z0-9_]+)\s*\([^()]*\)|\[\[.*?\]\]"
                        r"|\b(?:public|protected|private)\s*:", re.S)
TEMPLATE_ARGUMENTS = re.compile(r"<[^<>]*>")
NOT_A_MEMBER = re.compile(r"(?:using|typedef|friend|static|constexpr|inline|template|enum|class|struct|union|namespace|"
                          r"extern|return)\b|.*\boperator\b", re.S)
MEMBER = re.compile(r"(?:(?:mutable|const|volatile)\s+)*(?P<type>[\w:]+)(?P<rest>.*?)(?P<name>\w+)(?:\s*:\s*\w+)?$",
                    re.S)


@functools.cache
def enums():
    """The names of the enums that take at most 4 bytes, without those that a class elsewhere has too."""
    found = subprocess.run(
        ["git", "grep", "--untracked", "-hoE",
         r"(enum( class| struct)?|class|struct) +[A-Za-z_]\w*( *: *[a-z0-9_:]+)?", "--", "server", "iresearch"],
        cwd=ROOT, capture_output=True, text=True).stdout
    small, classes_too = set(), set()
    for line in found.splitlines():
        declared = re.match(r"(enum)?.*? +(\w+)(?: *: *(\S+))?$", line)
        if not declared[1]:
            classes_too.add(declared[2])
        elif not WIDE_ENUM.fullmatch(declared[3] or ""):
            small.add(declared[2])
    return small - classes_too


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
    """The declarations of each class between two offsets, which may be a class themselves: lists of (offset, text)."""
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
        yield declarations


def data_members(declarations):
    """The members that take part in the layout: (offset of the name, whether it is small, name)."""
    for begin, text in declarations:
        guarded = "_GUARDED_BY" in text
        kept = ANNOTATION.sub(spaces, text)
        declared = re.split(r"[={]", kept, maxsplit=1)[0].rstrip()
        plain = without_arguments(declared).strip()
        if not plain or "(" in plain or NOT_A_MEMBER.match(plain):
            if re.search(r"\}\s*\w+\s*$", kept) or re.search(r"\(\s*\*", plain):
                yield begin, False, ""
            continue
        member = MEMBER.match(plain)
        if not member or "<" in declared or re.search(r"[*&]", member["rest"]):
            yield begin, False, ""
            continue
        small = SMALL.fullmatch(member["type"]) or member["type"].rsplit("::", 1)[-1] in enums()
        yield begin + declared.rfind(member["name"]), bool(small) and not guarded, member["name"]


def check(source):
    if not re.search(r"\b(?:class|struct)\b", source.code):
        return
    changed = changed_lines(source.path)
    if changed is not None and not changed:
        return
    code = DIRECTIVE.sub(spaces, OTHER_BRANCH.sub(spaces, source.code))
    pairs = closings(code)
    if pairs is None:
        return
    for declarations in classes(code, pairs, 0, len(code)):
        members = list(data_members(declarations))
        small = [i for i, (_, is_small, _) in enumerate(members) if is_small]
        apart = [i for i in small if len(small) > 1 and i - 1 not in small and i + 1 not in small]
        new = [i for i in apart if changed is None or source.line(members[i][0]) in changed]
        for i in new[1:] if new and new[0] == small[0] and len(new) > 1 else new:
            offset, _, name = members[i]
            others = ", ".join([members[other][2] for other in small if other != i][:5])
            yield source.line(offset), (f"{name} stands apart from the other small members of its class: "
                                        f"declare it beside {others}")
