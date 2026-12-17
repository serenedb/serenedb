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

#include "index/merge/support/segment_dump.hpp"

#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/norm_column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/column/segment_norms.hpp>
#include <iresearch/formats/posting/block_index.hpp>
#include <iresearch/formats/term_reader.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <iresearch/storage/statistics/distinct_statistics.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <map>
#include <numeric>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "index/merge/support/segment_gen.hpp"
#include "postings_cursor.hpp"

namespace tests::merge {
namespace {

using irs::IndexFeatures;

std::vector<irs::doc_id_t> Renumber(const irs::SegmentView& segment) {
  const auto end =
    static_cast<irs::doc_id_t>(segment.Docs() + irs::doc_limits::min());
  std::vector<irs::doc_id_t> out(end, irs::doc_limits::invalid());
  const auto* mask = segment.Deleted();
  auto next = irs::doc_limits::min();
  for (auto doc = irs::doc_limits::min(); doc < end; ++doc) {
    if (!mask || !mask->Contains(doc)) {
      out[doc] = next++;
    }
  }
  return out;
}

std::vector<uint32_t> DumpNorms(const irs::SegmentView& segment,
                                const irs::FieldMeta& meta,
                                std::span<const irs::doc_id_t> renumber) {
  std::vector<uint32_t> out;
  if (!irs::IsSubsetOf(IndexFeatures::Norm, meta.index_features) ||
      !irs::field_limits::valid(meta.norm)) {
    return out;
  }
  const auto* norms = segment.Base().Reader().Norms().Column(meta.norm);
  if (norms == nullptr) {
    return out;
  }
  std::vector<uint32_t> values;
  for (size_t r = 0; r != norms->RegionCount(); ++r) {
    const auto& region = norms->Region(r);
    values.resize(region.end_doc - region.first_doc);
    norms->Decode(region.first_doc, values.size(), values.data());
    for (size_t i = 0; i != values.size(); ++i) {
      const auto doc = static_cast<irs::doc_id_t>(region.first_doc + i);
      if (doc < renumber.size() && irs::doc_limits::valid(renumber[doc])) {
        out.push_back(values[i]);
      }
    }
  }
  return out;
}

DumpField DumpOneField(const irs::SegmentView& segment,
                       const irs::TermReader& reader,
                       std::span<const irs::doc_id_t> renumber) {
  const auto& meta = reader.meta();
  DumpField out{.id = meta.id, .features = meta.index_features};
  std::set<irs::doc_id_t> docs;
  uint64_t postings = 0;
  for (auto it = reader.iterator(); it->next();) {
    DumpTerm term{.value = irs::bstring{it->value()}};
    PostingsCursor cursor{PostingsOf(reader, it->cookie(), meta.index_features),
                          meta.index_features, segment.Deleted()};
    for (auto doc = cursor.Next(); !irs::doc_limits::eof(doc);
         doc = cursor.Next()) {
      DumpPosting posting{.doc = renumber[doc], .freq = cursor.GetFreq()};
      if (auto* pos = cursor.Positions(); pos != nullptr) {
        const auto* offs = irs::get<irs::OffsAttr>(*pos);
        while (pos->next()) {
          posting.positions.push_back(pos->value());
          if (offs != nullptr) {
            posting.offsets.emplace_back(offs->start, offs->end);
          }
        }
      }
      docs.insert(posting.doc);
      term.postings.push_back(std::move(posting));
    }
    postings += term.postings.size();
    if (!term.postings.empty()) {
      out.terms.push_back(std::move(term));
    }
  }
  out.docs = docs.size();
  if (!segment.HasDeletes()) {
    out.stats_match_postings =
      reader.docs_count() == docs.size() &&
      (!reader.single_valued || postings == docs.size());
  }
  out.norms = DumpNorms(segment, meta, renumber);
  return out;
}

std::string ValueString(const duckdb::Value& value) {
  return value.IsNull() ? std::string{"NULL"} : value.ToString();
}

DumpColumn DumpOneColumn(const irs::SegmentReader& cs,
                         const irs::ColumnReader& col,
                         std::span<const irs::doc_id_t> renumber) {
  DumpColumn out{.id = col.Id(), .type = col.Type().ToString()};
  irs::ReadContext ctx{cs};
  auto state = col.InitScan(ctx);
  const auto* stored = col.Distinct();
  duckdb::DistinctStatistics rebuilt;
  duckdb::Vector hashes{duckdb::LogicalType::HASH, STANDARD_VECTOR_SIZE};
  for (uint64_t row = 0; row < col.RowCount();) {
    const auto take =
      std::min<uint64_t>(col.RowCount() - row, STANDARD_VECTOR_SIZE);
    duckdb::Vector vec{col.Type(), STANDARD_VECTOR_SIZE};
    col.Scan(state, vec, take);
    if (stored != nullptr) {
      rebuilt.Update(vec, take, hashes);
    }
    for (uint64_t k = 0; k != take; ++k) {
      const auto doc = row + k + irs::doc_limits::min();
      if (doc < renumber.size() && irs::doc_limits::valid(renumber[doc])) {
        out.values.push_back(ValueString(vec.GetValue(k)));
      }
    }
    row += take;
  }
  for (auto doc = col.RowCount() + irs::doc_limits::min();
       doc < renumber.size(); ++doc) {
    if (irs::doc_limits::valid(renumber[doc])) {
      out.values.emplace_back("NULL");
    }
  }
  if (stored != nullptr) {
    out.sketch_matches_values = stored->GetCount() == rebuilt.GetCount();
  }
  return out;
}

void AppendPostings(const DumpTerm& term, IndexFeatures features,
                    irs::doc_id_t base, std::vector<DumpPosting>& out) {
  const bool freq = irs::IsSubsetOf(IndexFeatures::Freq, features);
  const bool pos =
    irs::IsSubsetOf(IndexFeatures::Freq | IndexFeatures::Pos, features);
  const bool offs = pos && irs::IsSubsetOf(IndexFeatures::Offs, features);
  for (auto posting : term.postings) {
    posting.doc += base;
    if (!freq) {
      posting.freq = 0;
    }
    if (!pos) {
      posting.positions.clear();
    }
    if (!offs) {
      posting.offsets.clear();
    }
    out.push_back(std::move(posting));
  }
}

SegmentDump Permute(SegmentDump dump, std::span<const size_t> order) {
  std::vector<irs::doc_id_t> renumbered(order.size());
  for (size_t row = 0; row != order.size(); ++row) {
    renumbered[order[row]] =
      static_cast<irs::doc_id_t>(row + irs::doc_limits::min());
  }
  for (auto& field : dump.fields) {
    for (auto& term : field.terms) {
      for (auto& posting : term.postings) {
        posting.doc = renumbered[posting.doc - irs::doc_limits::min()];
      }
      std::ranges::sort(term.postings, {}, &DumpPosting::doc);
    }
    if (!field.norms.empty()) {
      const auto norms = field.norms;
      for (size_t row = 0; row != order.size(); ++row) {
        field.norms[row] = norms[order[row]];
      }
    }
  }
  for (auto& column : dump.columns) {
    const auto values = column.values;
    for (size_t row = 0; row != order.size(); ++row) {
      column.values[row] = values[order[row]];
    }
  }
  return dump;
}

std::string Escape(irs::bytes_view value) {
  return absl::CHexEscape(irs::ViewCast<char>(value));
}

std::string Describe(const DumpPosting& posting) {
  std::string out = absl::StrCat(posting.doc, " f", posting.freq);
  if (!posting.positions.empty()) {
    absl::StrAppend(&out, " p[", absl::StrJoin(posting.positions, ","), "]");
  }
  if (!posting.offsets.empty()) {
    absl::StrAppend(&out, " o[",
                    absl::StrJoin(posting.offsets, ",",
                                  [](std::string* s, const auto& o) {
                                    absl::StrAppend(s, o.first, "-", o.second);
                                  }),
                    "]");
  }
  return out;
}

template<typename T, typename Fn>
std::string FirstOf(std::string_view what, const std::vector<T>& expected,
                    const std::vector<T>& actual, Fn&& describe) {
  const auto n = std::min(expected.size(), actual.size());
  for (size_t i = 0; i != n; ++i) {
    if (!(expected[i] == actual[i])) {
      return absl::StrCat(what, " #", i, ": expected ", describe(expected[i]),
                          ", actual ", describe(actual[i]));
    }
  }
  if (expected.size() != actual.size()) {
    return absl::StrCat(what, ": expected ", expected.size(),
                        " entries, actual ", actual.size());
  }
  return {};
}

std::vector<std::string> DocSignatures(const SegmentDump& dump) {
  std::vector<std::string> out(dump.docs);
  for (const auto& field : dump.fields) {
    for (const auto& term : field.terms) {
      for (const auto& posting : term.postings) {
        absl::StrAppend(&out[posting.doc - irs::doc_limits::min()], "|t",
                        field.id, ":", Escape(term.value), ":", posting.freq,
                        ":", absl::StrJoin(posting.positions, ","), ":",
                        absl::StrJoin(posting.offsets, ",",
                                      [](std::string* s, const auto& o) {
                                        absl::StrAppend(s, o.first, "-",
                                                        o.second);
                                      }));
      }
    }
    for (size_t row = 0; row != field.norms.size(); ++row) {
      absl::StrAppend(&out[row], "|n", field.id, ":", field.norms[row]);
    }
  }
  for (const auto& column : dump.columns) {
    for (size_t row = 0; row != column.values.size(); ++row) {
      absl::StrAppend(&out[row], "|c", column.id, ":",
                      absl::CHexEscape(column.values[row]));
    }
  }
  return out;
}

}  // namespace

std::vector<duckdb::Value> LiveValues(const irs::SegmentView& segment,
                                      irs::field_id id) {
  const auto renumber = Renumber(segment);
  std::vector<duckdb::Value> out;
  const auto& cs = segment.Base().Reader();
  const auto* col = cs.Column(id);
  uint64_t rows = 0;
  if (col != nullptr) {
    irs::ReadContext ctx{cs};
    auto state = col->InitScan(ctx);
    rows = col->RowCount();
    for (uint64_t row = 0; row < rows;) {
      const auto take = std::min<uint64_t>(rows - row, STANDARD_VECTOR_SIZE);
      duckdb::Vector vec{col->Type(), STANDARD_VECTOR_SIZE};
      col->Scan(state, vec, take);
      for (uint64_t k = 0; k != take; ++k) {
        const auto doc = row + k + irs::doc_limits::min();
        if (doc < renumber.size() && irs::doc_limits::valid(renumber[doc])) {
          out.push_back(vec.GetValue(k));
        }
      }
      row += take;
    }
  }
  for (auto doc = rows + irs::doc_limits::min(); doc < renumber.size(); ++doc) {
    if (irs::doc_limits::valid(renumber[doc])) {
      out.emplace_back();
    }
  }
  return out;
}

SegmentDump Dump(const irs::SegmentView& segment) {
  const auto renumber = Renumber(segment);
  SegmentDump out{.docs = segment.LiveDocs()};
  for (const auto id : segment.FieldIds()) {
    if (const auto* reader = segment.Field(id); reader != nullptr) {
      auto field = DumpOneField(segment, *reader, renumber);
      if (!field.terms.empty()) {
        out.fields.push_back(std::move(field));
      }
    }
  }
  std::ranges::sort(out.fields, {}, &DumpField::id);
  const auto& cs = segment.Base().Reader();
  for (const auto* col : cs.Columns()) {
    out.columns.push_back(DumpOneColumn(cs, *col, renumber));
  }
  std::ranges::sort(out.columns, {}, &DumpColumn::id);
  return out;
}

std::string DictionaryStats(const irs::SegmentView& segment) {
  std::string out;
  const auto append_bound = [&](std::string_view name, irs::BoundPair bound) {
    absl::StrAppend(&out, name, bound.freq, "/", bound.norm);
  };
  std::vector<irs::field_id> ids{segment.FieldIds().begin(),
                                 segment.FieldIds().end()};
  std::ranges::sort(ids);
  for (const auto id : ids) {
    for (const auto* terms : segment.Fields(id)) {
      const bool bounds = terms->HasScoreBounds();
      absl::StrAppend(&out, "field ", id, " terms ", terms->size(), " docs ",
                      terms->docs_count(), " freq ", terms->total_term_freq(),
                      " bounds ", bounds, " min ",
                      irs::ViewCast<char>(terms->min()), " max ",
                      irs::ViewCast<char>(terms->max()), "\n");
      for (auto it = terms->iterator(); it->next();) {
        const auto& meta = it->cookie();
        absl::StrAppend(&out, irs::ViewCast<char>(it->value()), " ",
                        meta.docs_count, " ", meta.freq, " d", meta.doc_delta);
        if (meta.docs_count > irs::doc_limits::kBlockSize) {
          irs::BlockCursor<duckdb::InputFileReader> cursor;
          cursor.Arm(
            meta, irs::BlockIndexShapeOf(terms->meta().index_features, bounds));
          const duckdb::InputFileReader in{*terms->Handles().doc};
          const auto& index = cursor.Loaded(in);
          if (bounds) {
            append_bound(" root ", index.Root());
            for (uint32_t r = 0; r != index.Runs(); ++r) {
              append_bound(" run ", index.RunBound(r));
            }
          }
          for (uint32_t k = 0; k != index.Size(); ++k) {
            absl::StrAppend(&out, " ", index.Last(k));
            if (bounds) {
              append_bound(":", index.Bound(k));
            }
          }
        } else if (bounds && meta.docs_count > 1) {
          duckdb::InputFileReader in{*terms->Handles().doc};
          in.Seek(meta.doc_start);
          irs::bstring bound(in.Read<irs::byte_type>(), 0);
          in.ReadData(bound.data(), bound.size());
          absl::StrAppend(&out, " bound ",
                          absl::BytesToHexString(irs::ViewCast<char>(
                            irs::bytes_view{bound})));
        }
        absl::StrAppend(&out, "\n");
        auto seek = terms->iterator();
        if (!seek->seek(it->value()) || seek->value() != it->value() ||
            seek->cookie().docs_count != meta.docs_count) {
          absl::StrAppend(&out, "seek misses ",
                          irs::ViewCast<char>(it->value()), "\n");
        }
        if (terms->Lookup(it->value()).docs_count != meta.docs_count) {
          absl::StrAppend(&out, "lookup misses ",
                          irs::ViewCast<char>(it->value()), "\n");
        }
        uint32_t read = 0;
        terms->ReadDocs(it->value(), [&](irs::doc_id_t) {
          ++read;
          return true;
        });
        if (read != meta.docs_count) {
          absl::StrAppend(&out, "read ", read, " docs of ",
                          irs::ViewCast<char>(it->value()), "\n");
        }
      }
    }
  }
  return out;
}

SegmentDump Concat(std::span<const SegmentDump> inputs) {
  std::map<irs::field_id, IndexFeatures> features;
  std::map<irs::field_id, std::string> types;
  for (const auto& in : inputs) {
    for (const auto& field : in.fields) {
      const auto [it, fresh] = features.emplace(field.id, field.features);
      if (!fresh) {
        it->second &= field.features;
      }
    }
    for (const auto& column : in.columns) {
      types.emplace(column.id, column.type);
    }
  }

  std::map<irs::field_id, std::map<irs::bstring, std::vector<DumpPosting>>>
    terms;
  std::map<irs::field_id, std::vector<uint32_t>> norms;
  std::set<irs::field_id> with_norms;
  std::map<irs::field_id, std::vector<std::string>> values;
  irs::doc_id_t base = 0;
  for (const auto& in : inputs) {
    for (const auto& [id, merged] : features) {
      const auto it = std::ranges::find(in.fields, id, &DumpField::id);
      const DumpField* field = it != in.fields.end() ? &*it : nullptr;
      if (field != nullptr) {
        for (const auto& term : field->terms) {
          AppendPostings(term, merged, base, terms[id][term.value]);
        }
      }
      if (!irs::IsSubsetOf(IndexFeatures::Norm, merged)) {
        continue;
      }
      auto& out = norms[id];
      if (field != nullptr && !field->norms.empty()) {
        with_norms.insert(id);
        out.insert(out.end(), field->norms.begin(), field->norms.end());
      } else {
        out.insert(out.end(), in.docs, 0);
      }
    }
    for (const auto& [id, type] : types) {
      auto& out = values[id];
      const auto it = std::ranges::find(in.columns, id, &DumpColumn::id);
      if (it != in.columns.end()) {
        out.insert(out.end(), it->values.begin(), it->values.end());
      } else {
        out.insert(out.end(), in.docs, "NULL");
      }
    }
    base += static_cast<irs::doc_id_t>(in.docs);
  }

  SegmentDump out{.docs = base};
  for (const auto& [id, merged] : features) {
    DumpField field{.id = id, .features = merged};
    std::set<irs::doc_id_t> docs;
    for (auto& [value, postings] : terms[id]) {
      for (const auto& posting : postings) {
        docs.insert(posting.doc);
      }
      field.terms.push_back(DumpTerm{.value = value, .postings = postings});
    }
    field.docs = docs.size();
    if (with_norms.contains(id)) {
      field.norms = std::move(norms[id]);
    }
    if (!field.terms.empty()) {
      out.fields.push_back(std::move(field));
    }
  }
  for (const auto& [id, type] : types) {
    out.columns.push_back(
      DumpColumn{.id = id, .type = type, .values = std::move(values[id])});
  }
  return out;
}

SegmentDump ExpectedMerge(std::span<const irs::SegmentView* const> inputs) {
  std::vector<SegmentDump> dumps;
  dumps.reserve(inputs.size());
  for (const auto* input : inputs) {
    dumps.push_back(Dump(*input));
  }
  return Concat(dumps);
}

SegmentDump ExpectedSortedMerge(std::span<const irs::SegmentView* const> inputs,
                                const std::vector<irs::SortKey>& spec) {
  auto expected = ExpectedMerge(inputs);
  std::vector<std::vector<duckdb::Value>> keys(spec.size());
  for (const auto* input : inputs) {
    for (size_t k = 0; k != spec.size(); ++k) {
      auto values = LiveValues(*input, spec[k].column);
      keys[k].insert(keys[k].end(), std::make_move_iterator(values.begin()),
                     std::make_move_iterator(values.end()));
    }
  }
  std::vector<size_t> order(expected.docs);
  std::iota(order.begin(), order.end(), size_t{0});
  std::ranges::stable_sort(order, [&](size_t lhs, size_t rhs) {
    for (size_t k = 0; k != spec.size(); ++k) {
      const auto cmp = CompareKeyValues(keys[k][lhs], keys[k][rhs], spec[k]);
      if (cmp != 0) {
        return cmp < 0;
      }
    }
    return false;
  });
  return Permute(std::move(expected), order);
}

SegmentDump AlignTies(SegmentDump expected, const SegmentDump& actual,
                      const irs::SegmentView& segment,
                      const std::vector<irs::SortKey>& spec) {
  if (expected.docs != actual.docs) {
    return expected;
  }
  std::vector<std::vector<duckdb::Value>> keys;
  for (const auto& key : spec) {
    keys.push_back(LiveValues(segment, key.column));
  }
  const auto tied = [&](size_t lhs, size_t rhs) {
    for (size_t k = 0; k != keys.size(); ++k) {
      if (CompareKeyValues(keys[k][lhs], keys[k][rhs], spec[k]) != 0) {
        return false;
      }
    }
    return true;
  };
  const auto want = DocSignatures(expected);
  const auto have = DocSignatures(actual);
  std::vector<size_t> order(expected.docs);
  for (size_t begin = 0; begin != order.size();) {
    auto end = begin + 1;
    while (end != order.size() && tied(begin, end)) {
      ++end;
    }
    std::map<std::string_view, std::vector<size_t>> rows;
    for (auto row = end; row != begin; --row) {
      rows[want[row - 1]].push_back(row - 1);
    }
    std::vector<size_t> unmatched;
    for (auto row = begin; row != end; ++row) {
      auto& same = rows[have[row]];
      if (same.empty()) {
        unmatched.push_back(row);
        continue;
      }
      order[row] = same.back();
      same.pop_back();
    }
    std::vector<size_t> left;
    for (const auto& [signature, rest] : rows) {
      left.insert(left.end(), rest.begin(), rest.end());
    }
    std::ranges::sort(left);
    for (size_t i = 0; i != unmatched.size(); ++i) {
      order[unmatched[i]] = left[i];
    }
    begin = end;
  }
  return Permute(std::move(expected), order);
}

std::string Describe(const SegmentDump& dump) {
  std::string out = absl::StrCat("docs ", dump.docs, "\n");
  for (const auto& field : dump.fields) {
    absl::StrAppend(&out, "field ", field.id, " features ",
                    static_cast<uint32_t>(field.features), " docs ", field.docs,
                    " terms ", field.terms.size(), "\n");
    for (const auto& term : field.terms) {
      absl::StrAppend(&out, "  term \"", Escape(term.value), "\"\n");
      for (const auto& posting : term.postings) {
        absl::StrAppend(&out, "    ", Describe(posting), "\n");
      }
    }
    if (!field.norms.empty()) {
      absl::StrAppend(&out, "  norms ", absl::StrJoin(field.norms, " "), "\n");
    }
  }
  for (const auto& column : dump.columns) {
    absl::StrAppend(&out, "column ", column.id, " ", column.type, "\n");
    for (const auto& value : column.values) {
      absl::StrAppend(&out, "  ", absl::CHexEscape(value), "\n");
    }
  }
  return out;
}

std::string FirstDifference(const SegmentDump& expected,
                            const SegmentDump& actual) {
  if (expected.docs != actual.docs) {
    return absl::StrCat("docs: expected ", expected.docs, ", actual ",
                        actual.docs);
  }
  auto ids = [](const auto& items) {
    std::vector<irs::field_id> out;
    for (const auto& item : items) {
      out.push_back(item.id);
    }
    return out;
  };
  if (auto diff = FirstOf("field id", ids(expected.fields), ids(actual.fields),
                          [](irs::field_id id) { return absl::StrCat(id); });
      !diff.empty()) {
    return diff;
  }
  for (size_t f = 0; f != expected.fields.size(); ++f) {
    const auto& e = expected.fields[f];
    const auto& a = actual.fields[f];
    const auto where = absl::StrCat("field ", e.id);
    if (e.features != a.features) {
      return absl::StrCat(where, " features: expected ",
                          static_cast<uint32_t>(e.features), ", actual ",
                          static_cast<uint32_t>(a.features));
    }
    if (e.docs != a.docs) {
      return absl::StrCat(where, " docs: expected ", e.docs, ", actual ",
                          a.docs);
    }
    if (!a.stats_match_postings) {
      return absl::StrCat(
        where, ": stored document count does not match its postings");
    }
    std::vector<irs::bstring> e_terms;
    std::vector<irs::bstring> a_terms;
    for (const auto& t : e.terms) {
      e_terms.push_back(t.value);
    }
    for (const auto& t : a.terms) {
      a_terms.push_back(t.value);
    }
    if (auto diff = FirstOf(absl::StrCat(where, " term"), e_terms, a_terms,
                            [](const irs::bstring& v) {
                              return absl::StrCat("\"", Escape(v), "\"");
                            });
        !diff.empty()) {
      return diff;
    }
    for (size_t t = 0; t != e.terms.size(); ++t) {
      if (auto diff =
            FirstOf(absl::StrCat(where, " term \"", Escape(e.terms[t].value),
                                 "\" posting"),
                    e.terms[t].postings, a.terms[t].postings,
                    [](const DumpPosting& p) { return Describe(p); });
          !diff.empty()) {
        return diff;
      }
    }
    if (auto diff =
          FirstOf(absl::StrCat(where, " norm of doc"), e.norms, a.norms,
                  [](uint32_t v) { return absl::StrCat(v); });
        !diff.empty()) {
      return diff;
    }
  }
  if (auto diff =
        FirstOf("column id", ids(expected.columns), ids(actual.columns),
                [](irs::field_id id) { return absl::StrCat(id); });
      !diff.empty()) {
    return diff;
  }
  for (size_t c = 0; c != expected.columns.size(); ++c) {
    const auto& e = expected.columns[c];
    const auto& a = actual.columns[c];
    if (e.type != a.type) {
      return absl::StrCat("column ", e.id, " type: expected ", e.type,
                          ", actual ", a.type);
    }
    if (e.sketch_matches_values != a.sketch_matches_values) {
      return absl::StrCat("column ", e.id,
                          ": stored distinct-count sketch does not match the "
                          "sketch of its values");
    }
    if (auto diff = FirstOf(absl::StrCat("column ", e.id, " row"), e.values,
                            a.values, [](const std::string& v) { return v; });
        !diff.empty()) {
      return diff;
    }
  }
  return {};
}

std::string RowGroupMisfit(const irs::SegmentView& segment,
                           uint64_t row_group_size) {
  const auto* cs = &segment.Base().Reader();
  const uint64_t rows = segment.Docs();
  std::vector<uint64_t> starts{cs->RowGroupStarts().begin(),
                               cs->RowGroupStarts().end()};
  if (starts.empty()) {
    for (uint64_t start = 0; start < rows; start += row_group_size) {
      starts.push_back(start);
    }
  }
  starts.push_back(rows);
  for (const auto* col : cs->Columns()) {
    const auto blocks = col->DataBlocks();
    size_t group = 0;
    for (size_t b = 0; b != blocks.size(); ++b) {
      const auto first = col->DataBlockFirstRow(b);
      const auto end = first + blocks[b].tuple_count;
      while (starts[group + 1] <= first) {
        ++group;
      }
      if (end > starts[group + 1]) {
        return absl::StrCat("column ", col->Id(), " block ", b, " [", first,
                            ", ", end, ") crosses the row group start ",
                            starts[group + 1]);
      }
    }
  }
  return {};
}

}  // namespace tests::merge
