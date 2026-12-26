"""Point at the abseil, fast_float or iresearch counterpart of a call our C++ doesn't use."""
import re

RANGES_WITH_ABSL = (
    "adjacent_find", "all_of", "any_of", "binary_search", "contains",
    "contains_subrange", "copy", "copy_backward", "copy_if", "copy_n", "count",
    "count_if", "distance", "equal", "equal_range", "fill", "fill_n", "find",
    "find_end", "find_first_of", "find_if", "find_if_not", "for_each",
    "generate", "generate_n", "includes", "inplace_merge", "is_heap",
    "is_heap_until", "is_partitioned", "is_permutation", "is_sorted",
    "is_sorted_until", "lexicographical_compare", "lower_bound", "make_heap",
    "max_element", "merge", "min_element", "minmax_element", "mismatch", "move",
    "move_backward", "next_permutation", "none_of", "nth_element",
    "partial_sort", "partial_sort_copy", "partition", "partition_copy",
    "partition_point", "pop_heap", "prev_permutation", "push_heap",
    "remove_copy", "remove_copy_if", "replace", "replace_copy",
    "replace_copy_if", "replace_if", "reverse", "reverse_copy", "rotate",
    "rotate_copy", "sample", "search", "search_n", "set_difference",
    "set_intersection", "set_symmetric_difference", "set_union", "shuffle",
    "sort", "sort_heap", "stable_partition", "stable_sort", "swap_ranges",
    "transform", "unique_copy", "upper_bound",
)

BANNED = [
    (
        ("std::ranges::",),
        re.compile(r"\bstd::ranges::(" + "|".join(RANGES_WITH_ABSL) + r")\s*\("),
        "absl::c_{name} (a projection becomes a lambda)",
    ),
    (
        ("std::unordered_", "_hash_map", "_hash_set"),
        re.compile(
            r"\b(std::unordered_(?:multi)?(?:map|set)"
            r"|absl::(?:flat|node)_hash_(?:map|set))\b"
        ),
        "irs::containers::FlatHashMap, FlatHashSet, NodeHashMap or NodeHashSet",
    ),
    (
        ("unordered_", "absl/container/"),
        re.compile(
            r"#\s*include\s*<(unordered_(?:map|set)"
            r"|absl/container/(?:flat|node)_hash_(?:map|set)\.h)>"
        ),
        "the iresearch/utils/containers header",
    ),
    (
        ("printf",),
        re.compile(r"(?<![\w:])(?:std::)?(v?(?:f|s|sn)?printf)\s*\("),
        "absl::StrFormat, absl::StrAppendFormat, absl::FPrintF or absl::SNPrintF",
    ),
    (
        ("std::vformat", "std::format", "std::print"),
        re.compile(r"\bstd::(v?format(?:_to(?:_n)?)?|print(?:ln)?)\s*\("),
        "absl::StrFormat or absl::StrAppendFormat (fmt only where neither fits)",
    ),
    (
        ("sto", "strto", "from_chars", "ato", "scanf"),
        re.compile(
            r"(?<![\w:])(?:std::)?(sto(?:i|l|ll|ul|ull|f|d|ld)|from_chars"
            r"|ato(?:i|l|ll|f)|strto(?:l|ll|ul|ull|f|d|ld)|v?(?:f|s)?scanf)"
            r"\s*\("
        ),
        "fast_float::from_chars",
    ),
    (
        ("absl::call_once", "absl::once_flag"),
        re.compile(r"\b(absl::(?:call_once|once_flag))\b"),
        "irs::Lazy or irs::BlockingOnce (a thread that waits for a function that "
        "throws is never woken by absl)",
    ),
]

EXCEPTIONS: dict[str, set[str]] = {
    f"iresearch/utils/containers/{kind}.hpp": {
        f"absl::{kind}",
        f"absl/container/{kind}.h",
    }
    for kind in ("flat_hash_map", "flat_hash_set", "node_hash_map", "node_hash_set")
}


def check(source):
    allowed = EXCEPTIONS.get(source.path, ())
    for words, regex, instead in BANNED:
        if not any(word in source.text for word in words):
            continue
        for m in regex.finditer(source.code):
            if m.group(1) not in allowed:
                yield source.line(m.start()), f"use {instead.format(name=m.group(1))} instead of {m.group(1)}"
