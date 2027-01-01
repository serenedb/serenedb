#!/usr/bin/env python3
"""Generate tests/bench/micro/literal_lookup.cpp.

Benchmarks the best data structure for a *compile-time set of string literals*
across size x length-distribution x {case-sensitive, case-insensitive}, with a
50/50 hit/miss runtime query stream (keys are runtime values so the optimizer
cannot constant-fold the lookup -- the pitfall that makes naive TrivialSet
microbenchmarks lie).

Structures: linear scan, sorted+binary, std::unordered_set, absl::flat_hash_set
keyed by std::string / std::string_view (DuckDB's case_insensitive_set_view_t) /
duckdb::string_t, absl::node_hash_set (DuckDB's case_insensitive_set_t), userver
TrivialSet.
"""
import random
import zlib
from pathlib import Path

SIZES = [10, 32, 100, 1000]
DISTS = ["varied", "same", "short"]
POOL = 256  # query pool size (power of 2)

rng = random.Random(1234567)
ALPHA = "abcdefghijklmnopqrstuvwxyz0123456789_"


def gen_len(dist):
    if dist == "same":
        return 12
    if dist == "short":
        return rng.randint(2, 10)
    return rng.randint(3, 24)


def gen_unique(n, dist):
    """n unique lowercase keys; 'varied' = lengths 3..24, 'same' = length 12, 'short' = lengths 2..10."""
    out, seen = [], set()
    while len(out) < n:
        ln = gen_len(dist)
        s = "".join(rng.choice(ALPHA) for _ in range(ln))
        if s[0].isdigit():
            s = "k" + s[1:]
        if s not in seen:
            seen.add(s)
            out.append(s)
    return out


def gen_misses(n, dist, member_set):
    out, seen = [], set()
    while len(out) < n:
        ln = gen_len(dist)
        s = "".join(rng.choice(ALPHA) for _ in range(ln))
        if s[0].isdigit():
            s = "k" + s[1:]
        if s not in member_set and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def mixed_case(s, salt):
    # deterministic per-char case flip so CI lookups actually fold case
    r = random.Random(zlib.crc32(s.encode()) ^ salt)
    return "".join(c.upper() if (c.isalpha() and r.random() < 0.5) else c for c in s)


def cpp_str(s):
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'


def build():
    parts = []
    bench_lines = []
    query_globals = []

    for size in SIZES:
        for dist in DISTS:
            keys = gen_unique(size, dist)
            tag = f"{size}_{dist}"

            # compile-time literal array (lowercase keys)
            arr = ",\n    ".join(cpp_str(k) for k in keys)
            parts.append(f"constexpr std::string_view kLit_{tag}[] = {{\n    {arr}}};")
            # TrivialSet (one object; CS via Contains, CI via ContainsICase)
            parts.append(
                f"#ifdef SDB_ENABLE_TRIVIAL_BIMAP\n"
                f"constexpr auto kTriv_{tag} = duckdb::MakeTrivialSet<kLit_{tag}>();\n"
                f"#endif  // SDB_ENABLE_TRIVIAL_BIMAP")
            # runtime query pools (CS exact-case, CI mixed-case)
            half = POOL // 2
            hit_keys = [rng.choice(keys) for _ in range(half)]
            misses = gen_misses(half, dist, set(keys))
            cs_q = hit_keys + misses
            rng.shuffle(cs_q)
            ci_q = [mixed_case(k, i) for i, k in enumerate(hit_keys)] + \
                   [mixed_case(m, i + 7) for i, m in enumerate(misses)]
            rng.shuffle(ci_q)

            cs_init = ",\n    ".join(cpp_str(s) for s in cs_q)
            ci_init = ",\n    ".join(cpp_str(s) for s in ci_q)
            query_globals.append(f"static const std::vector<std::string> qCs_{tag} = {{\n    {cs_init}}};")
            query_globals.append(f"static const std::vector<std::string> qCi_{tag} = {{\n    {ci_init}}};")

    # ---- emit cells ----
    def cell(fn, helper, struct_expr, q, guard=None):
        nm = f"{fn}"
        body = (
            f"static void {nm}(benchmark::State& s) {{ {helper}(s, {struct_expr}, {q}); }}\n"
            f"BENCHMARK({nm});")
        if guard:
            body = f"#ifdef {guard}\n{body}\n#endif  // {guard}"
        bench_lines.append(body)

    for size in SIZES:
        for dist in DISTS:
            tag = f"{size}_{dist}"
            qcs, qci = f"qCs_{tag}", f"qCi_{tag}"
            # build runtime structures lazily via Get* (defined in template helpers)
            arr = f"kLit_{tag}"
            # --- CS ---
            cell(f"cs_linear_{tag}", "RunLinearCS", arr, qcs)
            cell(f"cs_sorted_{tag}", "RunSortedCS", f"GetSorted({arr})", qcs)
            cell(f"cs_std_{tag}", "RunHash", f"GetStdCs({arr})", qcs)
            cell(f"cs_abslflat_{tag}", "RunHash", f"GetAbslFlatCs({arr})", qcs)
            cell(f"cs_abslnode_{tag}", "RunHash", f"GetAbslNodeCs({arr})", qcs)
            cell(f"cs_abslflatview_{tag}", "RunHash", f"GetAbslFlatViewCs({arr})", qcs)
            cell(f"cs_abslflatstrt_{tag}", "RunHashStringT", f"GetAbslFlatStringTCs({arr})", qcs)
            cell(f"cs_trivial_{tag}", "RunTrivCs", f"kTriv_{tag}", qcs,
                 guard="SDB_ENABLE_TRIVIAL_BIMAP")
            # --- CI ---
            cell(f"ci_linear_{tag}", "RunLinearCI", arr, qci)
            cell(f"ci_sorted_{tag}", "RunSortedCI", f"GetSortedCI({arr})", qci)
            cell(f"ci_std_{tag}", "RunHash", f"GetStdCi({arr})", qci)
            cell(f"ci_abslflat_{tag}", "RunHash", f"GetAbslFlatCi({arr})", qci)
            cell(f"ci_abslnode_{tag}", "RunHash", f"GetAbslNodeCi({arr})", qci)
            cell(f"ci_abslflatview_{tag}", "RunHash", f"GetAbslFlatViewCi({arr})", qci)
            cell(f"ci_abslflatstrt_{tag}", "RunHashStringT", f"GetAbslFlatStringTCi({arr})", qci)
            cell(f"ci_stdbad_{tag}", "RunHash", f"GetStdCiBad({arr})", qci)
            cell(f"ci_abslflatbad_{tag}", "RunHash", f"GetAbslFlatCiBad({arr})", qci)
            cell(f"ci_abslnodebad_{tag}", "RunHash", f"GetAbslNodeCiBad({arr})", qci)
            cell(f"ci_trivial_{tag}", "RunTrivCi", f"kTriv_{tag}", qci,
                 guard="SDB_ENABLE_TRIVIAL_BIMAP")

    return "\n\n".join(parts), "\n".join(query_globals), "\n\n".join(bench_lines)


LITERALS, QUERIES, BENCHES = build()

CPP = f'''////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
// GENERATED by scripts/perf/gen_literal_lookup_bench.py -- do not edit by hand.
//
// Which data structure is fastest for a COMPILE-TIME set of string literals?
// Dimensions: size {{10,32,100,1000}} x length {{varied,same,short}} x {{CS,CI}}, 50/50
// hit/miss. Query keys are RUNTIME std::string (no constant-folding). Pin to one
// core on a quiet box: taskset -c N ... --benchmark_repetitions=10 \\
//   --benchmark_report_aggregates_only=true --benchmark_min_time=0.3s

#include <benchmark/benchmark.h>

#include <algorithm>
#include <array>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include <absl/container/flat_hash_set.h>
#include <absl/hash/hash.h>
#include <absl/strings/match.h>

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/utils/string/util.hpp"
#ifdef SDB_ENABLE_TRIVIAL_BIMAP
#include "duckdb/common/trivial_map.hpp"
#endif  // SDB_ENABLE_TRIVIAL_BIMAP

namespace {{

using duckdb::CaseInsensitiveStringEquality;
using duckdb::CaseInsensitiveStringHashFunction;
using duckdb::StringUtil;

// ============================ literal sets ============================
{LITERALS}

// ============================ query pools =============================
{QUERIES}

// ===================== runtime structure builders =====================
template <std::size_t N>
const std::vector<std::string_view>& GetSorted(const std::string_view (&a)[N]) {{
  static const std::vector<std::string_view> v = [&] {{
    std::vector<std::string_view> r(a, a + N);
    absl::c_sort(r);
    return r;
  }}();
  return v;
}}
template <std::size_t N>
const std::vector<std::string_view>& GetSortedCI(const std::string_view (&a)[N]) {{
  static const std::vector<std::string_view> v = [&] {{
    std::vector<std::string_view> r(a, a + N);
    absl::c_sort(r, [](std::string_view x, std::string_view y) {{ return StringUtil::CILessThan(x, y); }});
    return r;
  }}();
  return v;
}}
template <std::size_t N>
const std::unordered_set<std::string>& GetStdCs(const std::string_view (&a)[N]) {{
  static const std::unordered_set<std::string> s(a, a + N);
  return s;
}}
template <std::size_t N>
const std::unordered_set<std::string, CaseInsensitiveStringHashFunction, CaseInsensitiveStringEquality>&
GetStdCi(const std::string_view (&a)[N]) {{
  static const std::unordered_set<std::string, CaseInsensitiveStringHashFunction, CaseInsensitiveStringEquality>
      s(a, a + N);
  return s;
}}
template <std::size_t N>
const absl::flat_hash_set<std::string>& GetAbslFlatCs(const std::string_view (&a)[N]) {{
  static const absl::flat_hash_set<std::string> s(a, a + N);
  return s;
}}
template <std::size_t N>
const absl::flat_hash_set<std::string, CaseInsensitiveStringHashFunction, CaseInsensitiveStringEquality>&
GetAbslFlatCi(const std::string_view (&a)[N]) {{
  static const absl::flat_hash_set<std::string, CaseInsensitiveStringHashFunction, CaseInsensitiveStringEquality>
      s(a, a + N);
  return s;
}}
template <std::size_t N>
const irs::containers::NodeHashSet<std::string>& GetAbslNodeCs(const std::string_view (&a)[N]) {{
  static const irs::containers::NodeHashSet<std::string> s(a, a + N);
  return s;
}}
template <std::size_t N>
const duckdb::case_insensitive_set_t& GetAbslNodeCi(const std::string_view (&a)[N]) {{
  static const duckdb::case_insensitive_set_t s(a, a + N);
  return s;
}}
template <std::size_t N>
const absl::flat_hash_set<std::string_view>& GetAbslFlatViewCs(const std::string_view (&a)[N]) {{
  static const absl::flat_hash_set<std::string_view> s(a, a + N);
  return s;
}}
template <std::size_t N>
const duckdb::case_insensitive_set_view_t& GetAbslFlatViewCi(const std::string_view (&a)[N]) {{
  static const duckdb::case_insensitive_set_view_t s(a, a + N);
  return s;
}}
template <typename SetT, std::size_t N>
SetT MakeStringTSet(const std::string_view (&a)[N]) {{
  SetT s;
  for (auto v : a) {{
    s.emplace(v.data(), static_cast<uint32_t>(v.size()));
  }}
  return s;
}}
struct StringTCiHash {{
  std::size_t operator()(const duckdb::string_t& s) const {{ return StringUtil::CIHash(s.AsView()); }}
}};
struct StringTCiEquality {{
  bool operator()(const duckdb::string_t& a, const duckdb::string_t& b) const {{
    return absl::EqualsIgnoreCase(a.AsView(), b.AsView());
  }}
}};
using StringTCsSet = absl::flat_hash_set<duckdb::string_t>;
using StringTCiSet = absl::flat_hash_set<duckdb::string_t, StringTCiHash, StringTCiEquality>;
template <std::size_t N>
const StringTCsSet& GetAbslFlatStringTCs(const std::string_view (&a)[N]) {{
  static const StringTCsSet s = MakeStringTSet<StringTCsSet>(a);
  return s;
}}
template <std::size_t N>
const StringTCiSet& GetAbslFlatStringTCi(const std::string_view (&a)[N]) {{
  static const StringTCiSet s = MakeStringTSet<StringTCiSet>(a);
  return s;
}}
// "bad CI": NATIVE (case-sensitive) hash + CIEquals. Intentionally inconsistent
// (equal keys hash to different buckets), so mixed-case hits MISS -- this is NOT a
// correct CI set. It exists only to isolate the CIHash cost: its speed ~= native
// hash + miss path, so (real-CI - bad-CI) ~= the per-lookup CIHash penalty.
template <std::size_t N>
const std::unordered_set<std::string, std::hash<std::string>, CaseInsensitiveStringEquality>&
GetStdCiBad(const std::string_view (&a)[N]) {{
  static const std::unordered_set<std::string, std::hash<std::string>, CaseInsensitiveStringEquality> s(a, a + N);
  return s;
}}
template <std::size_t N>
const absl::flat_hash_set<std::string, absl::Hash<std::string>, CaseInsensitiveStringEquality>&
GetAbslFlatCiBad(const std::string_view (&a)[N]) {{
  static const absl::flat_hash_set<std::string, absl::Hash<std::string>, CaseInsensitiveStringEquality> s(a, a + N);
  return s;
}}
template <std::size_t N>
const irs::containers::NodeHashSet<std::string, absl::Hash<std::string>, CaseInsensitiveStringEquality>&
GetAbslNodeCiBad(const std::string_view (&a)[N]) {{
  static const irs::containers::NodeHashSet<std::string, absl::Hash<std::string>, CaseInsensitiveStringEquality> s(a, a + N);
  return s;
}}

// ============================ lookup loops ============================
// One lookup per benchmark iteration -> reported Time is ns/lookup (+ a constant
// index/mask shared by every structure, so comparisons are fair).
template <std::size_t N>
void RunLinearCS(benchmark::State& s, const std::string_view (&a)[N], const std::vector<std::string>& q) {{
  std::size_t i = 0, m = q.size() - 1;
  for (auto _ : s) {{
    i = (i + 1) & m;
    std::string_view key = q[i];
    bool found = false;
    for (std::size_t j = 0; j < N; ++j) {{ if (a[j] == key) {{ found = true; break; }} }}
    benchmark::DoNotOptimize(found);
  }}
}}
template <std::size_t N>
void RunLinearCI(benchmark::State& s, const std::string_view (&a)[N], const std::vector<std::string>& q) {{
  std::size_t i = 0, m = q.size() - 1;
  for (auto _ : s) {{
    i = (i + 1) & m;
    std::string_view key = q[i];
    bool found = false;
    for (std::size_t j = 0; j < N; ++j) {{ if (absl::EqualsIgnoreCase(a[j], key)) {{ found = true; break; }} }}
    benchmark::DoNotOptimize(found);
  }}
}}
void RunSortedCS(benchmark::State& s, const std::vector<std::string_view>& v, const std::vector<std::string>& q) {{
  std::size_t i = 0, m = q.size() - 1;
  for (auto _ : s) {{
    i = (i + 1) & m;
    bool found = std::binary_search(v.begin(), v.end(), std::string_view(q[i]));
    benchmark::DoNotOptimize(found);
  }}
}}
void RunSortedCI(benchmark::State& s, const std::vector<std::string_view>& v, const std::vector<std::string>& q) {{
  std::size_t i = 0, m = q.size() - 1;
  for (auto _ : s) {{
    i = (i + 1) & m;
    std::string_view key = q[i];
    auto it = std::lower_bound(v.begin(), v.end(), key,
                               [](std::string_view x, std::string_view y) {{ return StringUtil::CILessThan(x, y); }});
    bool found = it != v.end() && absl::EqualsIgnoreCase(*it, key);
    benchmark::DoNotOptimize(found);
  }}
}}
// Look up the std::string key directly: each hash set uses ITS OWN default
// hash/eq for CS, and DuckDB's CIHash/CIEquals for CI. count(const string&) is
// exact-key (no transparency needed), zero-copy.
template <typename SetT>
void RunHash(benchmark::State& s, const SetT& set, const std::vector<std::string>& q) {{
  std::size_t i = 0, m = q.size() - 1;
  for (auto _ : s) {{
    i = (i + 1) & m;
    benchmark::DoNotOptimize(set.count(q[i]));
  }}
}}
template <typename SetT>
void RunHashStringT(benchmark::State& s, const SetT& set, const std::vector<std::string>& q) {{
  std::size_t i = 0, m = q.size() - 1;
  for (auto _ : s) {{
    i = (i + 1) & m;
    benchmark::DoNotOptimize(set.count(duckdb::string_t(q[i].data(), static_cast<uint32_t>(q[i].size()))));
  }}
}}
template <typename SetT>
void RunTrivCs(benchmark::State& s, const SetT& set, const std::vector<std::string>& q) {{
  std::size_t i = 0, m = q.size() - 1;
  for (auto _ : s) {{
    i = (i + 1) & m;
    benchmark::DoNotOptimize(set.Contains(std::string_view(q[i])));
  }}
}}
template <typename SetT>
void RunTrivCi(benchmark::State& s, const SetT& set, const std::vector<std::string>& q) {{
  std::size_t i = 0, m = q.size() - 1;
  for (auto _ : s) {{
    i = (i + 1) & m;
    benchmark::DoNotOptimize(set.ContainsICase(std::string_view(q[i])));
  }}
}}
// ================================ cells ===============================
{BENCHES}

}}  // namespace
'''

out = Path("tests/bench/micro/literal_lookup.cpp")
out.write_text(CPP)
print(f"wrote {out} ({CPP.count(chr(10))} lines)")
