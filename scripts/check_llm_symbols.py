"""Replace Unicode symbols commonly inserted by LLMs."""

import re

REPLACEMENTS = {
    "\u00d7": "x",      # × -> x
    "\u2192": "->",     # → -> ->
    "\u2190": "<-",     # ← -> <-
    "\u2194": "<->",    # ↔ -> <->
    "\u21d2": "=>",     # ⇒ -> =>
    "\u21d0": "<=",     # ⇐ -> <=
    "\u21d4": "<=>",    # ⇔ -> <=>
    "\u2196": "<-",     # ↖ -> <-
    "\u2197": "->",     # ↗ -> ->
    "\u2198": "->",     # ↘ -> ->
    "\u2199": "<-",     # ↙ -> <-
    "\u21a6": "->",     # ↦ -> ->
    "\u27f6": "->",     # ⟶ -> ->
    "\u27f5": "<-",     # ⟵ -> <-
    "\u27f7": "<->",    # ⟷ -> <->
    "\u27f9": "=>",     # ⟹ -> =>
    "\u27f8": "<=",     # ⟸ -> <=
    "\u27fa": "<=>",    # ⟺ -> <=>
    "\u2018": "'",      # ‘ -> '
    "\u2019": "'",      # ’ -> '
    "\u201c": '"',      # “ -> "
    "\u201d": '"',      # ” -> "
    "\u2014": "--",     # — -> --
    "\u2013": "-",      # – -> -
    "\u2026": "...",    # … -> ...
    "\u2212": "-",      # − -> -
    "\u2217": "*",      # ∗ -> *
    "\u00a0": " ",      #   -> space
    "\u00f7": "/",      # ÷ -> /
    "\u2260": "!=",     # ≠ -> !=
    "\u2264": "<=",     # ≤ -> <=
    "\u2265": ">=",     # ≥ -> >=
}

SYMBOLS = re.compile("[" + "".join(REPLACEMENTS) + "]")
EXCEPTIONS = {
    "scripts/check_llm_symbols.py",
}


def fix(source):
    if source.text.isascii() or source.path in EXCEPTIONS:
        return None
    found = sorted({m.group(0) for m in SYMBOLS.finditer(source.text)})
    if not found:
        return None
    text = SYMBOLS.sub(lambda m: REPLACEMENTS[m.group(0)], source.text)
    return text, "replaced " + ", ".join(f"U+{ord(c):04X} by {REPLACEMENTS[c]!r}" for c in found)
