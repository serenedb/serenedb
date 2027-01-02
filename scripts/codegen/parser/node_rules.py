"""
What the names in a grammar rule say: how a node is filled from the rule, and how the rule prints it.

See "Nodes" in grammar_types.yml for the names.
"""

import re
from dataclasses import dataclass

from transformer_plan import (
    ChoiceNode,
    ListMacroNode,
    LiteralNode,
    NamedNode,
    OptionalNode,
    ParensNode,
    ReferenceNode,
    RepeatNode,
    SequenceNode,
    UnsupportedRule,
    is_syntax_only_child,
    plan_value,
)

STATEMENT = "Statement"
EMPTY = ('""', "{}")
STATEMENT_TYPES = ("std::unique_ptr<SQLStatement>", "std::unique_ptr<CreateInfo>", "std::unique_ptr<AlterInfo>")
TEXT_FORMATS = {"Identifier": "Name", "std::string": "Label"}
SQL_TEXT = "server/parser/sql_text.hpp"
STACK_DEPTH = "iresearch/utils/system/stack_depth.hpp"


@dataclass
class Node:
    name: str
    rules: list
    header: str


def find_nodes(asts, headers):
    """
    The rules that are called like a class of the syntax tree and have named parts, or are a choice between rules that have
    them. A rule that leads to another node isn't one itself: it only says what stands before that node.
    """
    defined = {}
    for path, text in headers.items():
        for name in re.findall(r"^(?:class|struct) (\w+)\b[^;{]*\{", text, re.MULTILINE):
            defined.setdefault(name, path)
    nodes = {}
    for name, ast in asts.items():
        is_choice = isinstance(ast, ChoiceNode) and all(isinstance(rule, ReferenceNode) for rule in ast.alternatives)
        rules = [rule.name for rule in ast.alternatives] if is_choice else [name]
        if name in defined and all(has_members(asts.get(rule)) for rule in rules):
            nodes[name] = Node(name, rules, defined[name])
    return [node for node in nodes.values() if not any(rule in nodes for rule in rules_below(asts, node.name)[1:])]


def indent(lines):
    return [f"\t{line}" for line in lines]


def join_words(lines):
    """Keywords that follow each other are one call."""
    joined = []
    for line in lines:
        words = re.fullmatch(r'(\t*sql\.Word\("[^"]*)"\);', line)
        before = re.fullmatch(r'(\t*sql\.Word\("[^"]*)"\);', joined[-1]) if words and joined else None
        if before:
            joined[-1] = f'{before[1]} {words[1].split(chr(34))[1]}");'
        else:
            joined.append(line)
    return joined


def constant_of(member, constant):
    return constant if constant in ("true", "false") else f"std::remove_cvref_t<decltype({member})>::{constant}"


def is_dropped(ast):
    return isinstance(ast, NamedNode) and ast.member == "_"


def parts_of(ast):
    return ast.children if isinstance(ast, SequenceNode) else [ast]


def has_members(ast):
    return any(isinstance(part, NamedNode) for part in parts_of(ast))


def next_rules(ast):
    if isinstance(ast, ReferenceNode):
        return [ast.name]
    if isinstance(ast, (SequenceNode, ChoiceNode)):
        parts = ast.children if isinstance(ast, SequenceNode) else ast.alternatives
        return [name for part in parts for name in next_rules(part)]
    return []


def rules_below(asts, rule):
    """The rule and those that it leads to through parts without a name."""
    found = [rule]
    for name in found:
        found += dict.fromkeys(below for below in next_rules(asts.get(name)) if below not in found)
    return found


class NodeRules:
    def __init__(self, generator, asts, headers):
        self.generator = generator
        self.asts = asts
        self.nodes = find_nodes(asts, headers)
        self.node_of_rule = {rule: node.name for node in self.nodes for rule in node.rules}
        self.seen = {}

    def is_noise(self, ast):
        return is_syntax_only_child(ast, self.generator.syntax_only_rules)

    def type_of(self, rule):
        info = self.generator.rule_types.get(rule)
        return info.cpp_type if info else None

    def constant(self, ast):
        """The value that a rule always returns."""
        info = self.generator.rule_types.get(ast.name) if isinstance(ast, ReferenceNode) else None
        return None if info is None or info.constant is None else self.generator.constant_text(ast.name)

    def has_names(self, ast):
        """Whether names in it, or in the rules it refers to without a name, say more about the same node."""
        if isinstance(ast, NamedNode):
            return not is_dropped(ast)
        if isinstance(ast, ReferenceNode):
            return self.rule_has_names(ast.name)
        if isinstance(ast, (SequenceNode, ChoiceNode)):
            return any(map(self.has_names, ast.children if isinstance(ast, SequenceNode) else ast.alternatives))
        if isinstance(ast, (OptionalNode, RepeatNode)):
            return self.has_names(ast.child)
        return isinstance(ast, ParensNode) and self.has_names(ast.inner)

    def rule_has_names(self, rule):
        if rule not in self.seen:
            self.seen[rule] = False
            self.seen[rule] = rule in self.asts and self.has_names(self.asts[rule])
        return self.seen[rule]

    # -- rule to node --------------------------------------------------------

    def fills(self, rule):
        return has_members(self.asts[rule])

    def fill(self, rule):
        """The body of a transform that puts the named parts of the rule into its node."""
        cpp_type = self.type_of(rule)
        is_pointer = cpp_type.startswith("std::unique_ptr<")
        create = f"auto result = std::make_unique<{self.node_of_rule.get(rule, '')}>();"
        if not is_pointer:
            create = f"{cpp_type} result;"
        elif rule not in self.node_of_rule:
            create = f"auto result = {cpp_type.replace('unique_ptr', 'make_unique')}();"
        own_type = f"std::unique_ptr<{self.node_of_rule.get(rule)}>"
        lines = []
        for index, part in enumerate(parts_of(self.asts[rule])):
            parsed = f"list_pr.GetChild({index})"
            if is_dropped(part):
                continue
            if isinstance(part, NamedNode):
                lines += self.fill_member(f"result{'->' if is_pointer else '.'}{part.member}", part, parsed)
            elif isinstance(part, ReferenceNode) and self.type_of(part.name) in (cpp_type, own_type):
                create = f"auto result = transformer.Transform<{self.type_of(part.name)}>({parsed});"
            elif not self.is_noise(part) and not (isinstance(part, OptionalNode) and self.is_noise(part.child)):
                raise UnsupportedRule(f"part {index + 1} has a value, but no name, and there is no function")
        parts = ["auto &list_pr = downCast<ListParseResult>(parse_result);"]
        if not any("list_pr" in line for line in [create, *lines]):
            parts = []
        return [*parts, create, *lines, "return result;"]

    def fill_member(self, member, part, parsed):
        ast, is_optional = part.child, isinstance(part.child, OptionalNode)
        if part.constant:
            assign = f"{member} = {constant_of(member, part.constant)};"
            if not is_optional:
                return [assign]
            return [f"if (downCast<OptionalParseResult>({parsed}).HasResult()) {{", f"\t{assign}", "}"]
        if not is_optional:
            return [f"Fill({member}, {self.parsed_value(ast, parsed)});"]
        if self.is_noise(ast.child):
            return [f"{member} = downCast<OptionalParseResult>({parsed}).HasResult();"]
        return [
            f"if (auto &optional = downCast<OptionalParseResult>({parsed}); optional.HasResult()) {{",
            f"\tFill({member}, {self.parsed_value(ast.child, 'optional.GetResult()')});",
            "}",
        ]

    def parsed_value(self, ast, parsed):
        return self.generator.value_expr(plan_value(ast, parsed, self.generator.syntax_only_rules))

    # -- node to text --------------------------------------------------------

    def includes(self, *others):
        files = sorted({node.header for node in self.nodes} | set(others))
        return "".join(f'#include "{file}"\n' for file in files)

    def source(self, header):
        return (
            f"{header}\n{self.includes(SQL_TEXT, STACK_DEPTH)}\nnamespace duckdb {{\n"
            + "".join(map(self.to_string, self.nodes))
            + "\n} // namespace duckdb\n"
        )

    def to_string(self, node):
        is_statement = self.type_of(node.rules[0]) in STATEMENT_TYPES
        try:
            paths = [self.path_to(rule) if is_statement else [rule] for rule in node.rules]
            lines = self.print_first([(ReferenceNode(path[0]), path) for path in paths])
        except UnsupportedRule as e:
            raise UnsupportedRule(f"can't print {node.name}: {e}") from None
        if is_statement:
            lines.append("sql.End();")
        lines = ["StackDepth::Check();", "SqlText sql;", *join_words(lines), "return std::move(sql).Take();"]
        body = "".join(f"{line}\n" for line in indent(lines))
        return f"\nstd::string {node.name}::ToString() const {{\n{body}}}\n"

    def path_to(self, rule):
        """The rules that lead from a statement to the rule, which add what stands before it."""
        paths = [[STATEMENT]]
        known = {STATEMENT}
        for path in paths:
            if path[-1] == rule:
                return path[1:]
            for name in next_rules(self.asts.get(path[-1])):
                if name not in known:
                    known.add(name)
                    paths.append([*path, name])
        raise UnsupportedRule(f"no statement leads to {rule}")

    def print_first(self, alternatives):
        """The first alternative that the members fit."""
        code, known = [], []
        for index, (conditions, (ast, path)) in enumerate(zip(self.deciding(alternatives), alternatives)):
            if any(before <= set(conditions) for before in known):
                raise UnsupportedRule(f"alternative {index + 1} is never written, one before it always fits")
            known.append(set(conditions))
            printed = self.print_ast(ast, path)
            if index + 1 == len(alternatives):
                return code + (["} else {", *indent(printed), "}"] if code else printed)
            if not conditions:
                raise UnsupportedRule(f"alternative {index + 1} always fits, those after it are never written")
            code += [f"{'} else ' if code else ''}if ({' && '.join(conditions)}) {{", *indent(printed)]
        raise UnsupportedRule("nothing in it has a name")

    def deciding(self, alternatives):
        """The conditions of each alternative. A value that may be empty decides only where no constant does."""
        every = [self.conditions(ast, path) for ast, path in alternatives]
        constant = [[each for each in conditions if not each.startswith("IsGiven(")] for conditions in every]
        return constant if all(constant[:-1]) else every

    def conditions(self, ast, path=()):
        """What the members say if this is written."""
        if is_dropped(ast):
            return []
        if isinstance(ast, NamedNode):
            return [] if isinstance(ast.child, OptionalNode) and not ast.constant else [self.condition(ast)]
        if isinstance(ast, SequenceNode):
            return [condition for child in ast.children for condition in self.conditions(child, path)]
        if isinstance(ast, ParensNode):
            return self.conditions(ast.inner, path)
        if isinstance(ast, ReferenceNode) and (ast.name in path or self.rule_has_names(ast.name)):
            return self.conditions(self.asts[ast.name], path)
        if isinstance(ast, ChoiceNode):
            followed = [child for child in ast.alternatives if isinstance(child, ReferenceNode) and child.name in path]
            if followed:
                return self.conditions(followed[0], path)
            each = list(dict.fromkeys(" && ".join(self.conditions(child)) for child in ast.alternatives if self.has_names(child)))
            if not each or not all(each):
                return []
            return ["(" + " || ".join(each) + ")"] if len(each) > 1 else each
        return []

    def condition(self, part):
        if part.constant:
            return f"{part.member} == {constant_of(part.member, part.constant)}"
        rule = self.asts.get(part.child.name) if isinstance(part.child, ReferenceNode) else part.child
        if isinstance(rule, ChoiceNode):
            constants = [self.constant(alternative) for alternative in rule.alternatives]
            if all(constants):
                return "(" + " || ".join(f"{part.member} == {constant}" for constant in constants) + ")"
            words = [self.words(alternative) for alternative in rule.alternatives if self.is_noise(alternative)]
            if len(words) == len(constants):
                spelled = ", ".join(f'"{" ".join(each)}"' for each in words)
                return f"IsSpelled({part.member}, {{{spelled}}})"
        return f"IsGiven({part.member})"

    def print_ast(self, ast, path=()):
        if isinstance(ast, LiteralNode):
            return [f'sql.Word("{ast.text}");']
        if isinstance(ast, NamedNode):
            return [] if is_dropped(ast) and isinstance(ast.child, OptionalNode) else self.print_named(ast)
        if isinstance(ast, SequenceNode):
            return [line for child in ast.children for line in self.print_ast(child, path)]
        if isinstance(ast, ParensNode):
            return ["sql.Open();", *self.print_ast(ast.inner, path), "sql.Close();"]
        if isinstance(ast, OptionalNode):
            return self.print_optional(ast.child)
        if isinstance(ast, RepeatNode):
            return self.print_each(ast.child)
        if isinstance(ast, ChoiceNode):
            return self.print_choice(ast, path)
        if isinstance(ast, ReferenceNode):
            if ast.name in path or self.rule_has_names(ast.name):
                return self.print_ast(self.asts[ast.name], path)
            if ast.name in self.generator.syntax_only_rules:
                return self.print_words(ast)
            raise UnsupportedRule(f"{ast.name} has a value, but no name")
        raise UnsupportedRule(f"a {type(ast).__name__} can't be printed")

    def print_choice(self, ast, path):
        followed = [child for child in ast.alternatives if isinstance(child, ReferenceNode) and child.name in path]
        alternatives = followed or self.named(ast.alternatives)
        return self.print_first([(child, path) for child in alternatives]) if alternatives else self.print_words(ast)

    def named(self, asts):
        """The ones with names. The others must be words, or parts that the node doesn't keep."""
        for ast in asts:
            rule = self.asts.get(ast.name) if isinstance(ast, ReferenceNode) else ast
            if not self.has_names(ast) and not is_dropped(rule) and not self.is_noise(ast):
                raise UnsupportedRule(f"{getattr(ast, 'name', 'a part')} has a value, but no name")
        return [ast for ast in asts if self.has_names(ast)]

    def print_optional(self, ast):
        if not self.named([ast]):
            return []
        if isinstance(ast, RepeatNode):
            return self.print_each(ast.child)
        resolved = self.asts[ast.name] if isinstance(ast, ReferenceNode) else ast
        alternatives = resolved.alternatives if isinstance(resolved, ChoiceNode) else [resolved]
        return self.print_given(alternatives)

    def print_each(self, ast):
        """Every option that the node has, in the order of the grammar."""
        resolved = self.asts[ast.name] if isinstance(ast, ReferenceNode) else ast
        alternatives = resolved.alternatives if isinstance(resolved, ChoiceNode) else [resolved]
        return [line for alternative in alternatives for line in self.print_given([alternative])]

    def print_given(self, alternatives):
        code, known = [], []
        for ast in self.named(alternatives):
            conditions = self.conditions(ast)
            if conditions in known:
                continue
            if not conditions:
                raise UnsupportedRule("nothing says when an optional part is there")
            known.append(conditions)
            code += [f"{'} else ' if code else ''}if ({' && '.join(conditions)}) {{", *indent(self.print_ast(ast))]
        return [*code, "}"] if code else []

    def print_named(self, part):
        ast, is_optional = part.child, isinstance(part.child, OptionalNode)
        inner = ast.child if is_optional else ast
        if is_dropped(part):
            return self.print_words(inner)
        if part.constant:
            words = self.print_words(inner)
            return [f"if ({self.condition(part)}) {{", *indent(words), "}"] if is_optional else words
        if not is_optional:
            return self.print_value(part.member, inner)
        return [f"if (IsGiven({part.member})) {{", *indent(self.print_value(part.member, inner)), "}"]

    def words(self, ast):
        """The keywords of a part without a value, the first spelling of them."""
        if isinstance(ast, LiteralNode):
            return [ast.text]
        if isinstance(ast, SequenceNode):
            return [word for child in ast.children for word in self.words(child)]
        if isinstance(ast, ChoiceNode):
            return self.words(ast.alternatives[0])
        if isinstance(ast, OptionalNode):
            return []
        if isinstance(ast, NamedNode):
            return self.words(ast.child)
        if isinstance(ast, ReferenceNode) and ast.name in self.asts:
            return self.words(self.asts[ast.name])
        raise UnsupportedRule(f"a {type(ast).__name__} has no spelling of its own")

    def print_words(self, ast):
        words = " ".join(self.words(ast)).replace("( ", "(").replace(" )", ")")
        return [f'sql.Word("{words}");']

    def print_value(self, value, ast):
        if isinstance(ast, ParensNode):
            return ["sql.Open();", *self.print_value(value, ast.inner), "sql.Close();"]
        if isinstance(ast, (ListMacroNode, RepeatNode)):
            separator, inner = ("','", ast.inner) if isinstance(ast, ListMacroNode) else ("0", ast.child)
            return [f"sql.Each({value}, {separator}, [&](const auto &each) {{", *indent(self.print_value("each", inner)), "});"]
        if isinstance(ast, ReferenceNode):
            return self.print_rule(value, ast)
        if isinstance(ast, SequenceNode):
            values = [child for child in ast.children if not self.is_noise(child)]
            if len(values) == 1 and not isinstance(values[0], OptionalNode):
                return [
                    line
                    for child in ast.children
                    for line in (self.print_value(value, child) if child is values[0] else self.print_words(child))
                ]
        return [f"sql.Value({value});"]

    def print_rule(self, value, ast):
        matcher = self.generator.matcher_overrides.get(ast.name, {}).get("matcher")
        if matcher == "string_literal":
            return [f"sql.String({value});"]
        if self.generator.is_identifier(ast.name):
            return [f"sql.Name({value});"]
        rule = self.asts.get(ast.name)
        if self.constant(ast) or isinstance(rule, LiteralNode):
            return self.print_words(ast)
        if isinstance(rule, ChoiceNode) and any(map(self.constant, rule.alternatives)):
            return self.print_constants(value, rule.alternatives)
        if isinstance(rule, ChoiceNode):
            if all(map(self.is_noise, rule.alternatives)):
                return [f"sql.Value({value});"]
            references = [child for child in rule.alternatives if isinstance(child, ReferenceNode)]
            in_parens = [child for child in references if isinstance(self.asts.get(child.name), ParensNode)]
            rule = self.asts[in_parens[0].name] if in_parens else rule
        if isinstance(rule, (ParensNode, ListMacroNode)):
            return self.print_value(value, rule)
        if isinstance(rule, SequenceNode) and any(isinstance(child, LiteralNode) for child in rule.children):
            return self.print_value(value, rule)
        return [f"sql.{TEXT_FORMATS.get(self.type_of(ast.name), 'Value')}({value});"]

    def print_constants(self, value, alternatives):
        code = []
        for ast in alternatives:
            if constant := self.constant(ast):
                holds = f"!IsGiven({value})" if constant in EMPTY else f"{value} == {constant}"
                code += [f"{'} else ' if code else ''}if ({holds}) {{", *indent(self.print_words(ast))]
        others = [ast for ast in alternatives if not self.constant(ast)]
        if others:
            code += ["} else {", *indent(self.print_value(value, others[0]))]
        return [*code, "}"]
