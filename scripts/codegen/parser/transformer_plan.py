import re
from dataclasses import dataclass
from enum import Enum
from typing import List

from inline_grammar import PEGTokenType


# ---------------------------------------------------------------------------
# Grammar AST - mirrors the Matcher class hierarchy in matcher.cpp
# ---------------------------------------------------------------------------


class GrammarNode:
    pass


@dataclass
class LiteralNode(GrammarNode):
    """Keyword literal ('keyword'). Corresponds to KeywordMatcher."""

    text: str


@dataclass
class ReferenceNode(GrammarNode):
    """Reference to a named grammar rule. Resolved to another Matcher at build time."""

    name: str


@dataclass
class ParensNode(GrammarNode):
    """Parens(D) <- '(' D ')'. Anonymous ListMatcher; child[1] is D's result."""

    inner: GrammarNode


@dataclass
class ListMacroNode(GrammarNode):
    """List(D) <- D (',' D)* ','?. Anonymous ListMatcher."""

    inner: GrammarNode


@dataclass
class FunctionCallNode(GrammarNode):
    """Unknown macro call (not Parens or List). Not auto-generated."""

    func_name: str
    inner: GrammarNode


@dataclass
class SequenceNode(GrammarNode):
    """Ordered sequence of matchers. Corresponds to ListMatcher."""

    children: List[GrammarNode]


@dataclass
class ChoiceNode(GrammarNode):
    """Ordered choice A / B / C. Corresponds to ChoiceMatcher."""

    alternatives: List[GrammarNode]


@dataclass
class OptionalNode(GrammarNode):
    """Optional match A?. Corresponds to OptionalMatcher."""

    child: GrammarNode


@dataclass
class RepeatNode(GrammarNode):
    """Repeat match A+ (one or more). A* is represented as OptionalNode(RepeatNode)."""

    child: GrammarNode


@dataclass
class NamedNode(GrammarNode):
    """member:A holds A's value in the member, member=CONSTANT:A sets the member where A is written."""

    member: str
    constant: "str | None"
    child: GrammarNode


def tokens_to_ast(tokens):
    """
    Parse a flat PEGToken list into a GrammarNode AST tree.

    Grammar of PEG rule bodies (simplified):
      choice   = sequence ('/' sequence)*
      sequence = term+
      term     = atom ('?' | '*' | '+')?
      atom     = LITERAL | REFERENCE
                 | FUNCTION_CALL choice ')'
                 | '(' choice ')'
    """
    pos = [0]

    def peek():
        return tokens[pos[0]] if pos[0] < len(tokens) else None

    def consume():
        tok = tokens[pos[0]]
        pos[0] += 1
        return tok

    def parse_choice():
        alts = [parse_sequence()]
        while peek() and peek().type == PEGTokenType.OPERATOR and peek().text == "/":
            consume()
            alts.append(parse_sequence())
        return ChoiceNode(alts) if len(alts) > 1 else alts[0]

    def parse_sequence():
        children = []
        while True:
            token = peek()
            if token is None:
                break
            if token.type == PEGTokenType.OPERATOR and token.text in ("/", ")"):
                break
            children.append(parse_term())
        if not children:
            return SequenceNode([])
        return SequenceNode(children) if len(children) > 1 else children[0]

    def parse_term():
        token = peek()
        if token and token.type == PEGTokenType.NAME:
            member, _, constant = consume().text.partition("=")
            return NamedNode(member, constant or None, parse_term())
        node = parse_atom()
        token = peek()
        if token and token.type == PEGTokenType.OPERATOR and token.text in ("?", "*", "+"):
            op = consume().text
            if op == "?":
                return OptionalNode(node)
            if op == "*":
                return OptionalNode(RepeatNode(node))
            if op == "+":
                return RepeatNode(node)
            raise Exception("Unknown operator '{}'".format(op))
        return node

    def parse_atom():
        token = peek()
        if token is None:
            raise Exception("Unexpected end of tokens in grammar AST parse")
        if token.type == PEGTokenType.LITERAL:
            return LiteralNode(consume().text)
        if token.type == PEGTokenType.REFERENCE:
            return ReferenceNode(consume().text)
        if token.type == PEGTokenType.FUNCTION_CALL:
            func_name = consume().text
            inner = parse_choice()
            if peek() and peek().type == PEGTokenType.OPERATOR and peek().text == ")":
                consume()
            if func_name == "Parens":
                return ParensNode(inner)
            if func_name == "List":
                return ListMacroNode(inner)
            return FunctionCallNode(func_name, inner)
        if token.type == PEGTokenType.OPERATOR and token.text == "(":
            consume()
            inner = parse_choice()
            if peek() and peek().type == PEGTokenType.OPERATOR and peek().text == ")":
                consume()
            return inner
        raise Exception(f"Unexpected token in grammar AST parse: {token}")

    result = parse_choice()
    if pos[0] < len(tokens):
        raise Exception(f"Tokens remaining after grammar AST parse: {tokens[pos[0]:]}")
    return result


def to_snake_case(name):
    s1 = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", name)
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s1).lower()


def is_syntax_only_rule_body(node, syntax_only_rules):
    """Return true when an entire untyped rule has no semantic value."""
    if isinstance(node, (OptionalNode, RepeatNode)):
        return is_syntax_only_rule_body(node.child, syntax_only_rules)
    if isinstance(node, ChoiceNode):
        return all(is_syntax_only_rule_body(alternative, syntax_only_rules) for alternative in node.alternatives)
    if isinstance(node, SequenceNode):
        return all(is_syntax_only_rule_body(child, syntax_only_rules) for child in node.children)
    if isinstance(node, ParensNode):
        return is_syntax_only_rule_body(node.inner, syntax_only_rules)
    return is_syntax_only_child(node, syntax_only_rules)


def is_syntax_only_child(node, syntax_only_rules):
    """Return true when a sequence child can be ignored without losing presence information."""
    if isinstance(node, LiteralNode):
        return True
    if isinstance(node, ReferenceNode):
        return node.name in syntax_only_rules
    if isinstance(node, ChoiceNode):
        return all(is_syntax_only_child(alternative, syntax_only_rules) for alternative in node.alternatives)
    if isinstance(node, SequenceNode):
        return all(is_syntax_only_child(child, syntax_only_rules) for child in node.children)
    if isinstance(node, ParensNode):
        return is_syntax_only_child(node.inner, syntax_only_rules)
    return False


# ---------------------------------------------------------------------------
# Arguments of the hand-written bodies
# ---------------------------------------------------------------------------


class UnsupportedRule(Exception):
    pass


class ValueShape(Enum):
    SINGLE = "single"
    LIST = "list"
    REPEAT = "repeat"


@dataclass
class SemanticValue:
    shape: ValueShape
    rule_name: str
    parse_expr: str


@dataclass
class SequenceArg:
    var_name: str
    parse_expr: str
    is_optional: bool
    value: "SemanticValue | None"


def plan_value(node, parse_expr, syntax_only_rules):
    if isinstance(node, ReferenceNode):
        return SemanticValue(ValueShape.SINGLE, node.name, parse_expr)
    if isinstance(node, ListMacroNode) and isinstance(node.inner, ReferenceNode):
        return SemanticValue(ValueShape.LIST, node.inner.name, parse_expr)
    if isinstance(node, RepeatNode) and isinstance(node.child, ReferenceNode):
        return SemanticValue(ValueShape.REPEAT, node.child.name, parse_expr)
    if isinstance(node, ParensNode):
        return plan_value(node.inner, f"downCast<ListParseResult>({parse_expr}).GetChild(1)", syntax_only_rules)
    if isinstance(node, SequenceNode):
        semantic = [
            (child_idx, child)
            for child_idx, child in enumerate(node.children)
            if not is_syntax_only_child(child, syntax_only_rules)
        ]
        if len(semantic) == 1:
            child_idx, child = semantic[0]
            return plan_value(child, f"downCast<ListParseResult>({parse_expr}).GetChild({child_idx})", syntax_only_rules)
    raise UnsupportedRule(f"a {type(node).__name__} inside a sequence does not hold exactly one value")


def plan_sequence(node, syntax_only_rules):
    args = []
    name_counts = {}
    for child_idx, child in enumerate(node.children if isinstance(node, SequenceNode) else [node]):
        parse_expr = f"list_pr.GetChild({child_idx})"
        while isinstance(child, ParensNode):
            parse_expr = f"downCast<ListParseResult>({parse_expr}).GetChild(1)"
            child = child.inner
        if is_syntax_only_child(child, syntax_only_rules):
            continue
        is_optional = isinstance(child, OptionalNode)
        if not is_optional:
            value = plan_value(child, parse_expr, syntax_only_rules)
        elif is_syntax_only_child(child.child, syntax_only_rules):
            value = None
        else:
            value = plan_value(child.child, "optional.GetResult()", syntax_only_rules)
        var_name = to_snake_case(value.rule_name) if value else "has_result"
        name_count = name_counts.get(var_name, 0)
        name_counts[var_name] = name_count + 1
        if name_count:
            var_name = f"{var_name}_{name_count}"
        args.append(SequenceArg(var_name, parse_expr, is_optional, value))
    return args
