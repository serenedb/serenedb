import sys
from dataclasses import dataclass

try:
    import yaml
except ImportError:
    yaml = None


@dataclass
class GrammarTypeInfo:
    """Per-rule type metadata loaded from grammar_types.yml."""

    cpp_type: str
    pass_tokens: bool = False  # Pass the tokens of the rule to the hand-written body
    constant: "str | int | bool | None" = None  # What the rule returns instead of a hand-written body
    choice_transform: "str | None" = None  # The function that takes the alternative of every choice in the category


def load_grammar_types_yaml(types_file):
    if yaml is None:
        print("Error: PyYAML is required. Install with: pip install pyyaml", file=sys.stderr)
        sys.exit(1)

    if not types_file.is_file():
        print(f"Error: {types_file} not found.", file=sys.stderr)
        sys.exit(1)

    with types_file.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    if not isinstance(data, dict):
        print(f"Error: {types_file} is malformed (expected a top-level mapping).", file=sys.stderr)
        sys.exit(1)

    return data


def validate_grammar_types(types_file, data, rule_types, excluded_rules):
    matcher_overrides = data.get("matcher_rule_overrides", {})
    if not isinstance(matcher_overrides, dict):
        print(f"Error: matcher_rule_overrides in {types_file} must be a mapping.", file=sys.stderr)
        sys.exit(1)

    errors = []
    matcher_rules = set(matcher_overrides.keys())
    excluded_overlap = sorted(matcher_rules.intersection(excluded_rules))
    if excluded_overlap:
        errors.append("Rules cannot be listed in both matcher_rule_overrides and excluded_rules:")
        errors.extend(f"  - {name}" for name in excluded_overlap)

    for name, override in matcher_overrides.items():
        if not isinstance(override, dict):
            errors.append(f"matcher_rule_overrides entry for '{name}' must be a mapping")

    type_overlap = sorted(
        name
        for name in matcher_rules.intersection(rule_types)
        if isinstance(matcher_overrides[name], dict) and not matcher_overrides[name].get("allow_type_overlap")
    )
    if type_overlap:
        errors.append("Matcher override rules with normal return types must set allow_type_overlap: true:")
        errors.extend(f"  - {name}" for name in type_overlap)

    if errors:
        print(f"Error: {types_file} contains inconsistent rule metadata:", file=sys.stderr)
        for error in errors:
            print(error, file=sys.stderr)
        sys.exit(1)


def load_grammar_types(types_file):
    """
    Loads grammar_types.yml and returns (rule_types, excluded_rules) where
    rule_types maps rule name -> GrammarTypeInfo, and excluded_rules is
    the set of rules without a transform of their own.
    """
    data = load_grammar_types_yaml(types_file)

    rule_types = {}
    rule_to_source = {}  # tracks where each rule was first seen for error messages
    duplicates = []

    def register(name, source, info):
        name = str(name)
        if name in rule_types:
            duplicates.append(f"  '{name}' in '{source}' (already listed in '{rule_to_source[name]}')")
        else:
            rule_types[name] = info
            rule_to_source[name] = source

    # Top-level overrides: RuleName -> "type" string OR {type, pass_tokens} dict.
    overrides = data.get("overrides", {})
    if isinstance(overrides, dict):
        for name, value in overrides.items():
            if isinstance(value, str):
                register(name, "overrides", GrammarTypeInfo(value))
            elif isinstance(value, dict):
                info = GrammarTypeInfo(str(value.get("type", "")), bool(value.get("pass_tokens", False)))
                register(name, "overrides", info)

    # Category entries: CategoryName -> {type, choice_transform, rules: [RuleName or {RuleName: constant}, ...]}
    for key, value in data.items():
        if key in (
            "overrides",
            "excluded_rules",
            "matcher_rule_overrides",
            "packrat_memoized_rules",
            "collapsible_rules",
            "shared_transforms",
        ):
            continue
        if not isinstance(value, dict):
            continue
        cpp_type = value.get("type")
        rules = value.get("rules", [])
        if not cpp_type or not isinstance(rules, list):
            continue
        for rule in rules:
            for name, constant in rule.items() if isinstance(rule, dict) else [(rule, None)]:
                info = GrammarTypeInfo(
                    cpp_type=str(cpp_type),
                    pass_tokens=bool(value.get("pass_tokens", False)),
                    constant=constant,
                    choice_transform=value.get("choice_transform"),
                )
                register(name, key, info)

    if duplicates:
        print(f"Error: {types_file} contains duplicate rule listings:", file=sys.stderr)
        for msg in duplicates:
            print(msg, file=sys.stderr)
        sys.exit(1)

    excluded_rules = set(data.get("excluded_rules", []))
    validate_grammar_types(types_file, data, rule_types, excluded_rules)
    return rule_types, excluded_rules


def load_matcher_rule_overrides(types_file):
    """Load matcher_rule_overrides from grammar_types.yml."""
    data = load_grammar_types_yaml(types_file)

    overrides = data.get("matcher_rule_overrides", {})
    if not isinstance(overrides, dict):
        print(f"Error: matcher_rule_overrides in {types_file} must be a mapping.", file=sys.stderr)
        sys.exit(1)
    return overrides


def load_shared_transforms(types_file):
    """Load shared_transforms from grammar_types.yml. Returns the function of every rule that shares one."""
    data = load_grammar_types_yaml(types_file)

    functions = {}
    for function, rules in data.get("shared_transforms", {}).items():
        for rule in rules:
            if rule in functions:
                print(f"Error: shared_transforms in {types_file} lists '{rule}' twice.", file=sys.stderr)
                sys.exit(1)
            functions[rule] = function
    return functions


def load_rule_name_list(types_file, key, known_rules):
    """Load a list of grammar rule names from grammar_types.yml."""
    data = load_grammar_types_yaml(types_file)

    rules = data.get(key, [])
    if not isinstance(rules, list):
        print(f"Error: {key} in {types_file} must be a list.", file=sys.stderr)
        sys.exit(1)
    rules = [str(rule) for rule in rules]

    known_rules = set(known_rules)
    missing_rules = sorted(rule for rule in rules if rule not in known_rules)
    if missing_rules:
        print(f"Error: {key} in {types_file} contains unknown grammar rules:", file=sys.stderr)
        for rule in missing_rules:
            print(f"  - {rule}", file=sys.stderr)
        sys.exit(1)

    return rules
