#!/usr/bin/env python3
"""Generate the per-code-point Unicode property tables.

Emits checked-in headers, one table per property:

  third_party/icu-cmake/iresearch/utils/icu/segment/word_tables.hpp
    WbProp enum (19 classes), Extended_Pictographic flag, and a shift-8
    two-level lookup table (kWbStage1 u16 block ids over cp>>8, kWbStage2
    deduplicated 256-byte blocks). WbLookup(cp) is two dependent loads.

  third_party/icu-cmake/iresearch/utils/icu/utf8_case_tables.hpp
    Sorted {cp, to} pairs for simple (1:1, context-free) lower/upper case
    mappings from UnicodeData.txt fields 13/12, plus the generator-verified
    kSimpleCaseMaxUtf8Growth bound (UTF-8 byte growth per mapped codepoint).

  third_party/icu-cmake/iresearch/utils/icu/utf8_character_tables.hpp
    White_Space code points and the General_Category of every code point.

  third_party/icu-cmake/iresearch/utils/icu/utf8_grapheme_tables.hpp
    The UAX#29 grapheme cluster class of every code point (Grapheme_Cluster_
    Break refined by Extended_Pictographic and Indic_Conjunct_Break), its
    render width (East_Asian_Width and General_Category), and the UTF-8 lead
    bytes of the code points the fast path cannot pass over.

  third_party/icu-cmake/iresearch/utils/icu/segment/sentence_tables.hpp
    The UAX#29 Sentence_Break property of every code point and the UTF-8
    lead bytes of the code points that can end a sentence.

Inputs are UCD data files (not vendored; fetch or point at a checkout):
  UnicodeData.txt, PropList.txt, DerivedCoreProperties.txt, EastAsianWidth.txt,
  extracted/DerivedGeneralCategory.txt, auxiliary/WordBreakProperty.txt,
  auxiliary/GraphemeBreakProperty.txt, auxiliary/SentenceBreakProperty.txt,
  emoji/emoji-data.txt

Usage:
  python3 scripts/generate_unicode_tables.py --ucd-dir <dir>
  python3 scripts/generate_unicode_tables.py --download

The class/DFA design is derived from turbopuffer/alyze (MIT) and the table
compression recipe follows StringZilla's utf8_wordbreaks generator (Apache-2.0);
see the attribution note in the emitted headers.
"""

import argparse
import os
import re
import sys
import urllib.request

from generated_from import ROOT, Stamp

ICU_CMAKE = os.path.join(ROOT, "third_party", "icu-cmake")
UCD_VERSION_FALLBACK = "17.0.0"
UCD_BASE = "https://www.unicode.org/Public/{v}/ucd"

WB_PROPS = {
    "Other": 0,
    "CR": 1,
    "LF": 2,
    "Newline": 3,
    "Extend": 4,
    "ZWJ": 5,
    "Format": 6,
    "Regional_Indicator": 7,
    "Katakana": 8,
    "Hebrew_Letter": 9,
    "ALetter": 10,
    "Single_Quote": 11,
    "Double_Quote": 12,
    "MidNumLet": 13,
    "MidLetter": 14,
    "MidNum": 15,
    "Numeric": 16,
    "ExtendNumLet": 17,
    "WSegSpace": 18,
}

WB_ENUM_NAMES = [
    "kOther", "kCR", "kLF", "kNewline", "kExtend", "kZWJ", "kFormat", "kRI",
    "kKatakana", "kHebrew", "kALetter", "kSingleQuote", "kDoubleQuote",
    "kMidNumLet", "kMidLetter", "kMidNum", "kNumeric", "kExtendNumLet",
    "kWSegSpace",
]

EXT_PICT_FLAG = 0x80
NUM_CODEPOINTS = 0x110000
STAGE1_CODEPOINTS = 0x200100

RANGE_RE = re.compile(r"^([0-9A-F]+)(?:\.\.([0-9A-F]+))?\s*;\s*([\w]+)")

LICENSE_HEADER = """\
////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////
"""


def parse_ucd_version(path):
    with open(path, encoding="utf-8") as f:
        first = f.readline()
    m = re.search(r"-(\d+\.\d+\.\d+)\.txt", first)
    return m.group(1) if m else UCD_VERSION_FALLBACK


def parse_ranges(path, wanted):
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.split("#", 1)[0].strip()
            if not line:
                continue
            m = RANGE_RE.match(line)
            if not m:
                continue
            prop = m.group(3)
            if prop not in wanted:
                continue
            lo = int(m.group(1), 16)
            hi = int(m.group(2), 16) if m.group(2) else lo
            out.append((lo, hi, prop))
    return out


def build_wb_props(ucd_dir):
    props = bytearray(NUM_CODEPOINTS)
    for lo, hi, prop in parse_ranges(
            os.path.join(ucd_dir, "WordBreakProperty.txt"), WB_PROPS):
        for cp in range(lo, hi + 1):
            props[cp] = WB_PROPS[prop]
    for lo, hi, _ in parse_ranges(
            os.path.join(ucd_dir, "emoji-data.txt"),
            {"Extended_Pictographic"}):
        for cp in range(lo, hi + 1):
            props[cp] |= EXT_PICT_FLAG
    return props


GENERAL_CATEGORIES = [
    "Cn", "Lu", "Ll", "Lt", "Lm", "Lo", "Mn", "Mc", "Me", "Nd", "Nl", "No",
    "Pc", "Pd", "Ps", "Pe", "Pi", "Pf", "Po", "Sm", "Sc", "Sk", "So", "Zs",
    "Zl", "Zp", "Cc", "Cf", "Cs", "Co",
]

GRAPHEME_CLASSES = [
    "kGcOther", "kGcCR", "kGcLF", "kGcControl", "kGcExtend", "kGcExtendCb",
    "kGcLinker", "kGcZwj", "kGcRI", "kGcPrepend", "kGcSpacingMark", "kGcL",
    "kGcV", "kGcT", "kGcLV", "kGcLVT", "kGcExtPict", "kGcConsonant",
]

GRAPHEME_CLASS_OF = {
    ("Other", False, "None"): "kGcOther",
    ("CR", False, "None"): "kGcCR",
    ("LF", False, "None"): "kGcLF",
    ("Control", False, "None"): "kGcControl",
    ("Extend", False, "None"): "kGcExtend",
    ("Extend", False, "Extend"): "kGcExtendCb",
    ("Extend", False, "Linker"): "kGcLinker",
    ("ZWJ", False, "Extend"): "kGcZwj",
    ("Regional_Indicator", False, "None"): "kGcRI",
    ("Prepend", False, "None"): "kGcPrepend",
    ("SpacingMark", False, "None"): "kGcSpacingMark",
    ("L", False, "None"): "kGcL",
    ("V", False, "None"): "kGcV",
    ("T", False, "None"): "kGcT",
    ("LV", False, "None"): "kGcLV",
    ("LVT", False, "None"): "kGcLVT",
    ("Other", True, "None"): "kGcExtPict",
    ("Other", False, "Consonant"): "kGcConsonant",
}

GRAPHEME_SIMPLE = {"kGcOther", "kGcLF", "kGcControl", "kGcExtPict",
                   "kGcConsonant"}

GRAPHEME_WIDTH_SHIFT = 5

SENTENCE_PROPS = [
    "Other", "CR", "LF", "Extend", "Sep", "Format", "Sp", "Lower", "Upper",
    "OLetter", "Numeric", "ATerm", "SContinue", "STerm", "Close",
]

SENTENCE_ENDS = {"CR", "LF", "Sep", "ATerm", "STerm"}


def property_values(path, default, field=1, name=None):
    values = [default] * NUM_CODEPOINTS
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.split("#", 1)[0].strip()
            if not line:
                continue
            fields = [part.strip() for part in line.split(";")]
            if name is not None and fields[1] != name:
                continue
            first, _, last = fields[0].partition("..")
            lo = int(first, 16)
            hi = int(last, 16) if last else lo
            values[lo:hi + 1] = [fields[field]] * (hi - lo + 1)
    return values


def build_general_category(ucd_dir):
    names = property_values(
        os.path.join(ucd_dir, "DerivedGeneralCategory.txt"), "Cn")
    index = {name: i for i, name in enumerate(GENERAL_CATEGORIES)}
    return [index[name] for name in names], names


def build_white_space(ucd_dir):
    return sorted(cp for lo, hi, _ in parse_ranges(
        os.path.join(ucd_dir, "PropList.txt"), {"White_Space"})
        for cp in range(lo, hi + 1))


def render_width(category, east_asian_width):
    if category in ("Mn", "Me", "Cc", "Cs", "Zl", "Zp"):
        return 0
    if category == "Cf":
        return 1 if east_asian_width == "A" else 0
    if category == "Mc":
        return 2 if east_asian_width == "W" else 0
    if category == "Cn":
        return 1
    return 2 if east_asian_width in ("W", "F") else 1


def build_grapheme_props(ucd_dir, categories):
    breaks = property_values(
        os.path.join(ucd_dir, "GraphemeBreakProperty.txt"), "Other")
    pictographic = property_values(
        os.path.join(ucd_dir, "emoji-data.txt"), None,
        name="Extended_Pictographic")
    conjunct = property_values(
        os.path.join(ucd_dir, "DerivedCoreProperties.txt"), "None", field=2,
        name="InCB")
    widths = property_values(
        os.path.join(ucd_dir, "EastAsianWidth.txt"), "N")
    index = {name: i for i, name in enumerate(GRAPHEME_CLASSES)}
    props = bytearray(NUM_CODEPOINTS)
    simple = [True] * NUM_CODEPOINTS
    for cp in range(NUM_CODEPOINTS):
        key = (breaks[cp], pictographic[cp] is not None, conjunct[cp])
        cls = GRAPHEME_CLASS_OF.get(key)
        assert cls, f"U+{cp:04X} has the unknown grapheme class {key}"
        width = render_width(categories[cp], widths[cp])
        props[cp] = index[cls] | (width << GRAPHEME_WIDTH_SHIFT)
        simple[cp] = cls in GRAPHEME_SIMPLE
    return props, simple


def build_sentence_props(ucd_dir):
    names = property_values(
        os.path.join(ucd_dir, "SentenceBreakProperty.txt"), "Other")
    index = {name: i for i, name in enumerate(SENTENCE_PROPS)}
    return (bytearray(index[name] for name in names),
            [name in SENTENCE_ENDS for name in names])


def utf8_lead(cp):
    if cp < 0x80:
        return cp
    if cp < 0x800:
        return 0xC0 | (cp >> 6)
    if cp < 0x10000:
        return 0xE0 | (cp >> 12)
    return 0xF0 | (cp >> 18)


def leads_of(flags):
    leads = set()
    for cp in range(NUM_CODEPOINTS):
        if flags[cp]:
            leads.add(utf8_lead(cp))
    return sorted(leads)


def dedup_stage_tables(props):
    stage1 = []
    stage2 = []
    seen = {}
    for block_index in range(NUM_CODEPOINTS >> 8):
        block = bytes(props[block_index << 8:(block_index + 1) << 8])
        if block not in seen:
            seen[block] = len(stage2)
            stage2.append(block)
        stage1.append(seen[block])
    assert len(stage2) <= 0x100, "stage1 must fit uint8_t"
    return stage1, stage2


def emit_stage_tables(out, prefix, props):
    stage1, stage2 = dedup_stage_tables(props)
    flat2 = [b for block in stage2 for b in block]
    out.append("// clang-format off")
    out.append(
        f"ABSL_CACHELINE_ALIGNED inline constexpr std::array<uint8_t, "
        f"{len(stage1)}> {prefix}Stage1{{{{")
    out.append(fmt_rows(stage1, lambda v: f"{v},", 16))
    out.append("}};\n")
    out.append(
        f"ABSL_CACHELINE_ALIGNED inline constexpr std::array<uint8_t, "
        f"{len(flat2)}> {prefix}Stage2{{{{")
    out.append(fmt_rows(flat2, lambda v: f"0x{v:02x},", 12))
    out.append("}};")
    out.append("// clang-format on\n")
    return len(stage1) + len(flat2)


def emit_byte_list(out, name, values):
    out.append(
        f"inline constexpr std::array<uint8_t, {len(values)}> {name}{{")
    out.append(fmt_rows(values, lambda v: f"0x{v:02x},", 12))
    out.append("};\n")


def table_header(namespace, ucd_version):
    return [
        LICENSE_HEADER,
        "#pragma once\n",
        "// Generated by scripts/generate_unicode_tables.py from UCD "
        f"{ucd_version}. DO NOT EDIT.\n",
        "#include <absl/base/optimization.h>\n",
        "#include <array>\n#include <cstddef>\n#include <cstdint>\n",
        '#include "iresearch/utils/debug/assert.hpp"\n'
        '#include "iresearch/utils/compiler.hpp"\n',
        f"namespace {namespace} {{\n",
    ]


def lookup_function(name, prefix):
    return (
        f"IRS_FORCE_INLINE constexpr uint8_t {name}(uint32_t cp) noexcept {{\n"
        f"  SDB_ASSERT(cp < 0x110000);\n"
        f"  return {prefix}Stage2[size_t{{{prefix}Stage1[cp >> 8]}} * 256 + "
        f"(cp & 0xFF)];\n"
        f"}}\n")


def write_header(path, out, namespace):
    out.append(f"}}  // namespace {namespace}")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(out) + "\n")


def emit_character_tables(path, categories, white_space, ucd_version):
    namespace = "irs::utf8_utils"
    out = table_header(namespace, ucd_version)
    out.append(
        f"ABSL_CACHELINE_ALIGNED inline constexpr std::array<uint32_t, "
        f"{len(white_space)}> kWhiteSpaceTable{{")
    out.append(fmt_rows(white_space, lambda v: f"0x{v:x},", 8))
    out.append("};\n")
    out.append(
        f"inline constexpr std::array<uint16_t, {len(GENERAL_CATEGORIES)}> "
        f"kGeneralCategoryCodes{{")
    out.append(fmt_rows(
        GENERAL_CATEGORIES,
        lambda v: f"0x{ord(v[0]):02x}{ord(v[1]):02x},", 8))
    out.append("};\n")
    size = emit_stage_tables(out, "kGeneralCategory", categories)
    out.append(lookup_function("GeneralCategoryIndex", "kGeneralCategory"))
    write_header(path, out, namespace)
    return size


def emit_grapheme_tables(path, props, simple, ucd_version):
    namespace = "irs::utf8_utils"
    out = table_header(namespace, ucd_version)
    enum_body = fmt_rows(
        [f"{name} = {i}," for i, name in enumerate(GRAPHEME_CLASSES)],
        lambda v: v, 4)
    out.append(f"enum GraphemeClass : uint8_t {{\n{enum_body}\n}};\n")
    out.append(
        f"inline constexpr size_t kGcClassCount = {len(GRAPHEME_CLASSES)};\n"
        f"inline constexpr uint8_t kGcClassMask = 0x1F;\n"
        f"inline constexpr uint8_t kGcWidthShift = {GRAPHEME_WIDTH_SHIFT};\n")
    complex_leads = leads_of([not s for s in simple])
    invalid_leads = [0xC0, 0xC1] + list(range(0xF5, 0x100))
    emit_byte_list(out, "kGcComplexLeads",
                   sorted(set(complex_leads) | set(invalid_leads)))
    size = emit_stage_tables(out, "kGrapheme", props)
    out.append(lookup_function("GraphemeProps", "kGrapheme"))
    write_header(path, out, namespace)
    return size


def emit_bit_rows(out, name, rows):
    out.append(f"inline constexpr std::array<uint64_t, {len(rows)}> {name}{{")
    out.append(fmt_rows(rows, lambda v: f"0x{v:016x}ULL,", 3))
    out.append("};\n")


def emit_sentence_tables(path, props, ends, ucd_version):
    namespace = "irs::analysis::segment"
    out = table_header(namespace, ucd_version)
    enum_body = fmt_rows(
        [f"kSb{name} = {i}," for i, name in enumerate(SENTENCE_PROPS)],
        lambda v: v, 4)
    out.append(f"enum SbProp : uint8_t {{\n{enum_body}\n}};\n")
    emit_byte_list(out, "kSbEndLeads", leads_of(ends))
    two_byte = [0] * 32
    three_byte = [0] * (16 * 64)
    for cp in range(0x80, 0x10000):
        if ends[cp]:
            if cp < 0x800:
                two_byte[cp >> 6] |= 1 << (cp & 0x3F)
            else:
                three_byte[cp >> 6] |= 1 << (cp & 0x3F)
    emit_bit_rows(out, "kSbEndTwoByte", two_byte)
    emit_bit_rows(out, "kSbEndThreeByte", three_byte)
    size = emit_stage_tables(out, "kSb", props)
    out.append(lookup_function("SbLookup", "kSb"))
    write_header(path, out, namespace)
    return size


def dedup_blocks(props):
    padded = bytes(props) + bytes(STAGE1_CODEPOINTS - len(props))
    stage1 = []
    stage2 = []
    seen = {}
    for block_index in range(STAGE1_CODEPOINTS >> 8):
        block = padded[block_index << 8:(block_index + 1) << 8]
        if block not in seen:
            seen[block] = len(stage2)
            stage2.append(block)
        stage1.append(seen[block])
    assert len(stage2) < 0xFFFF, "stage1 must fit uint16_t"
    return stage1, stage2


def parse_simple_case(ucd_dir):
    lower = []
    upper = []
    with open(os.path.join(ucd_dir, "UnicodeData.txt"), encoding="utf-8") as f:
        for line in f:
            fields = line.rstrip("\n").split(";")
            if len(fields) < 15:
                continue
            cp = int(fields[0], 16)
            name = fields[1]
            if name.endswith("First>") or name.endswith("Last>"):
                assert not fields[12] and not fields[13], \
                    "range rows must not carry case mappings"
                continue
            if fields[12]:
                to = int(fields[12], 16)
                if to != cp:
                    upper.append((cp, to))
            if fields[13]:
                to = int(fields[13], 16)
                if to != cp:
                    lower.append((cp, to))
    lower.sort()
    upper.sort()
    return lower, upper


def utf8_len(cp):
    if cp < 0x80:
        return 1
    if cp < 0x800:
        return 2
    if cp < 0x10000:
        return 3
    return 4


def max_growth(*tables):
    growth = 0
    for table in tables:
        for cp, to in table:
            growth = max(growth, utf8_len(to) - utf8_len(cp))
    return growth


def fmt_rows(values, fmt, per_line, indent="  "):
    lines = []
    for i in range(0, len(values), per_line):
        lines.append(indent + " ".join(fmt(v) for v in values[i:i + per_line]))
    return "\n".join(lines)


def provenance(ucd_version):
    return (
        "// Generated by scripts/generate_unicode_tables.py from UCD "
        f"{ucd_version}. DO NOT EDIT.\n"
        "// Class set and table recipe derived from turbopuffer/alyze (MIT)\n"
        "// and StringZilla utf8_wordbreaks (Apache-2.0).\n")


def emit_word_break_tables(path, stage1, stage2, ucd_version):
    flat2 = [b for block in stage2 for b in block]
    enum_body = fmt_rows(
        [f"{name} = {i}," for i, name in enumerate(WB_ENUM_NAMES)],
        lambda v: v, 4)
    out = [LICENSE_HEADER]
    out.append("#pragma once\n")
    out.append(provenance(ucd_version))
    out.append("#include <absl/base/optimization.h>\n")
    out.append("#include <array>\n#include <cstdint>\n")
    out.append('#include "iresearch/utils/debug/assert.hpp"\n'
               '#include "iresearch/utils/compiler.hpp"\n')
    out.append("namespace irs::analysis::words {\n")
    out.append(f"enum WbProp : uint8_t {{\n{enum_body}\n}};\n")
    out.append(f"inline constexpr uint8_t kWbPropMask = 0x1F;\n"
               f"inline constexpr uint8_t kWbExtPictFlag = 0x80;\n"
               f"inline constexpr size_t kWbPropCount = {len(WB_ENUM_NAMES)};\n")
    out.append("// clang-format off")
    out.append(
        f"ABSL_CACHELINE_ALIGNED inline constexpr std::array<uint16_t, "
        f"{len(stage1)}> kWbStage1{{{{")
    out.append(fmt_rows(stage1, lambda v: f"{v},", 16))
    out.append("}};\n")
    out.append(
        f"ABSL_CACHELINE_ALIGNED inline constexpr std::array<uint8_t, "
        f"{len(flat2)}> kWbStage2{{{{")
    out.append(fmt_rows(flat2, lambda v: f"0x{v:02x},", 12))
    out.append("}};")
    out.append("// clang-format on\n")
    out.append(
        "inline constexpr uint32_t kWbMaxCp = kWbStage1.size() * 256 - 1;\n")
    out.append(
        "IRS_FORCE_INLINE constexpr uint8_t WbLookup(uint32_t cp) noexcept {\n"
        "  SDB_ASSERT(cp <= kWbMaxCp);\n"
        "  return kWbStage2[size_t{kWbStage1[cp >> 8]} * 256 + (cp & 0xFF)];\n"
        "}\n")
    out.append("static_assert(WbLookup(kWbMaxCp) == kOther);\n")
    out.append("}  // namespace irs::analysis::words")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(out) + "\n")
    return len(stage1) * 2 + len(flat2)


def emit_case_tables(path, lower, upper, growth, ucd_version):
    out = [LICENSE_HEADER]
    out.append("#pragma once\n")
    out.append(provenance(ucd_version))
    out.append("#include <absl/base/optimization.h>\n")
    out.append("#include <array>\n#include <cstdint>\n")
    out.append('#include "iresearch/utils/compiler.hpp"\n')
    out.append("namespace irs::utf8_utils {\n")
    out.append(
        "struct CaseMap {\n"
        "  uint32_t cp;\n"
        "  uint32_t to;\n\n"
        "  IRS_FORCE_INLINE bool operator==(CaseMap other) const noexcept {\n"
        "    return cp == other.cp;\n"
        "  }\n\n"
        "  IRS_FORCE_INLINE auto operator<=>(CaseMap other) const noexcept {\n"
        "    return cp <=> other.cp;\n"
        "  }\n"
        "};\n")
    out.append(
        f"inline constexpr uint32_t kSimpleCaseMaxUtf8Growth = {growth};\n")
    out.append("// clang-format off")
    for name, table in (("kSimpleLowerTable", lower),
                        ("kSimpleUpperTable", upper)):
        out.append(
            f"ABSL_CACHELINE_ALIGNED inline constexpr std::array<CaseMap, "
            f"{len(table)}> {name}{{{{CaseMap")
        out.append(fmt_rows(
            table, lambda v: f"{{0x{v[0]:x}, 0x{v[1]:x}}},", 4))
        out.append("}};\n")
    out.append("// clang-format on\n")
    out.append("}  // namespace irs::utf8_utils")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(out) + "\n")


def download_ucd(dest):
    os.makedirs(dest, exist_ok=True)
    base = UCD_BASE.format(v=UCD_VERSION_FALLBACK)
    for sub, name in (("auxiliary", "WordBreakProperty.txt"),
                      ("auxiliary", "GraphemeBreakProperty.txt"),
                      ("auxiliary", "SentenceBreakProperty.txt"),
                      ("emoji", "emoji-data.txt"), ("", "UnicodeData.txt"),
                      ("", "PropList.txt"), ("", "DerivedCoreProperties.txt"),
                      ("", "EastAsianWidth.txt"),
                      ("extracted", "DerivedGeneralCategory.txt")):
        url = "/".join(p for p in (base, sub, name) if p)
        path = os.path.join(dest, name)
        if not os.path.exists(path):
            print(f"fetching {url}")
            urllib.request.urlretrieve(url, path)
    return dest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ucd-dir")
    parser.add_argument("--download", action="store_true")
    args = parser.parse_args()

    if not args.ucd_dir and not args.download:
        parser.error("pass --ucd-dir or --download")
    ucd_dir = args.ucd_dir or download_ucd(
        os.path.join(ROOT, "build", "ucd"))

    ucd_version = parse_ucd_version(
        os.path.join(ucd_dir, "WordBreakProperty.txt"))
    tables_dir = os.path.join(ICU_CMAKE, "iresearch", "utils", "icu")
    segment_dir = os.path.join(tables_dir, "segment")
    os.makedirs(segment_dir, exist_ok=True)

    props = build_wb_props(ucd_dir)
    stage1, stage2 = dedup_blocks(props)
    wb_bytes = emit_word_break_tables(
        os.path.join(segment_dir, "word_tables.hpp"), stage1, stage2,
        ucd_version)
    print(f"segment/word_tables.hpp: stage1 {len(stage1)} x u16 + "
          f"stage2 {len(stage2)} blocks = {wb_bytes} bytes total")

    lower, upper = parse_simple_case(ucd_dir)
    growth = max_growth(lower, upper)
    assert growth <= 1, f"unexpected UTF-8 case growth {growth}"
    emit_case_tables(
        os.path.join(tables_dir, "utf8_case_tables.hpp"), lower, upper, growth,
        ucd_version)
    print(f"utf8_case_tables.hpp: lower {len(lower)} + upper {len(upper)} "
          f"entries, max utf8 growth {growth}")

    categories, category_names = build_general_category(ucd_dir)
    size = emit_character_tables(
        os.path.join(tables_dir, "utf8_character_tables.hpp"), categories,
        build_white_space(ucd_dir), ucd_version)
    print(f"utf8_character_tables.hpp: {size} bytes")

    props, simple = build_grapheme_props(ucd_dir, category_names)
    size = emit_grapheme_tables(
        os.path.join(tables_dir, "utf8_grapheme_tables.hpp"), props, simple,
        ucd_version)
    print(f"utf8_grapheme_tables.hpp: {size} bytes")

    props, ends = build_sentence_props(ucd_dir)
    size = emit_sentence_tables(
        os.path.join(segment_dir, "sentence_tables.hpp"), props, ends,
        ucd_version)
    print(f"segment/sentence_tables.hpp: {size} bytes")
    Stamp(ICU_CMAKE, __file__, outputs=[
        os.path.join(tables_dir, name)
        for name in ("segment/word_tables.hpp", "segment/sentence_tables.hpp",
                     "utf8_case_tables.hpp", "utf8_character_tables.hpp",
                     "utf8_grapheme_tables.hpp")
    ]).write()


if __name__ == "__main__":
    sys.exit(main())
