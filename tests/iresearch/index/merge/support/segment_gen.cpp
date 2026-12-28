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

#include "index/merge/support/segment_gen.hpp"

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/merge/doc_map.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <memory>

#include "index/doc_generator.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "insert_field.hpp"
#include "tests_shared.hpp"

namespace tests::merge {
namespace {

using irs::IndexFeatures;

struct OwnedMask {
  std::shared_ptr<const irs::DocumentMask> mask;
};

class MaskedView final : private OwnedMask, public irs::SegmentView {
 public:
  MaskedView(const irs::SegmentView& source,
             std::shared_ptr<const irs::DocumentMask> deleted)
    : OwnedMask{std::move(deleted)},
      irs::SegmentView{source.Base(), mask.get(), source.Patches(),
                       source.FirstRow()} {}
};

constexpr std::string_view kWords[] = {
  "alpha", "bravo", "charlie", "delta", "echo",   "foxtrot", "golf",
  "hotel", "india", "juliet",  "kilo",  "lima",   "mike",    "november",
  "oscar", "papa",  "quebec",  "romeo", "sierra", "tango",   "uniform"};

constexpr IndexFeatures kMixedFeatures[] = {
  IndexFeatures::None,
  IndexFeatures::Freq,
  IndexFeatures::Freq | IndexFeatures::Pos,
  IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs,
  IndexFeatures::Freq | IndexFeatures::Norm,
};

}  // namespace

std::span<const std::string_view> Words() { return kWords; }

std::vector<duckdb::LogicalType> ColumnTypes() {
  return {duckdb::LogicalType::BIGINT,
          duckdb::LogicalType::DOUBLE,
          duckdb::LogicalType::VARCHAR,
          duckdb::LogicalType::BOOLEAN,
          duckdb::LogicalType::BLOB,
          duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER),
          duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER},
                                       {"b", duckdb::LogicalType::VARCHAR}})};
}

size_t Generator::Uniform(size_t lo, size_t hi) {
  return std::uniform_int_distribution<size_t>{lo, hi}(_rng);
}

bool Generator::Coin(double p) { return std::bernoulli_distribution{p}(_rng); }

std::string Generator::Text(size_t max_words) {
  std::string out;
  const auto n = Uniform(1, max_words);
  for (size_t i = 0; i != n; ++i) {
    if (i != 0) {
      out.push_back(' ');
    }
    out += kWords[Uniform(0, std::size(kWords) - 1)];
  }
  return out;
}

duckdb::Value Generator::Value(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::BIGINT:
      return duckdb::Value::BIGINT(static_cast<int64_t>(Uniform(0, 1 << 20)) -
                                   (1 << 19));
    case duckdb::LogicalTypeId::DOUBLE:
      return duckdb::Value::DOUBLE(static_cast<double>(Uniform(0, 1000000)) /
                                   997.0);
    case duckdb::LogicalTypeId::VARCHAR:
      return duckdb::Value{Coin(0.05) ? std::string(4100 + Uniform(0, 64), 'x')
                                      : Text(6)};
    case duckdb::LogicalTypeId::BOOLEAN:
      return duckdb::Value::BOOLEAN(Coin(0.5));
    case duckdb::LogicalTypeId::BLOB: {
      std::string bytes(Uniform(0, 24), '\0');
      for (auto& c : bytes) {
        c = static_cast<char>(Uniform(0, 255));
      }
      return duckdb::Value::BLOB_RAW(bytes);
    }
    case duckdb::LogicalTypeId::LIST: {
      std::vector<duckdb::Value> items;
      const auto n = Uniform(0, 4);
      for (size_t i = 0; i != n; ++i) {
        items.push_back(
          duckdb::Value::INTEGER(static_cast<int32_t>(Uniform(0, 100))));
      }
      return duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
                                 std::move(items));
    }
    case duckdb::LogicalTypeId::STRUCT:
      return duckdb::Value::STRUCT(
        {{"a", duckdb::Value::INTEGER(static_cast<int32_t>(Uniform(0, 9)))},
         {"b", duckdb::Value{Text(2)}}});
    default:
      return duckdb::Value{type};
  }
}

OwnedSegment::OwnedSegment(irs::WrittenSegment written)
  : irs::WrittenSegment{std::move(written)},
    irs::SegmentView{irs::WrittenSegment::View()} {}

SegmentPtr Own(irs::WrittenSegment written) {
  if (!written.segment) {
    return nullptr;
  }
  return std::make_shared<const OwnedSegment>(std::move(written));
}

SegmentPtr Own(std::optional<irs::WrittenSegment> merged) {
  return merged ? Own(std::move(*merged)) : nullptr;
}

tests::IndexOptions WriterOptions(uint32_t row_group_size,
                                  irs::ColumnOptionsProvider columns,
                                  std::vector<irs::SortKey> sort,
                                  irs::AnnFieldsByColumn anns) {
  tests::IndexOptions options;
  options.fields =
    tests::FieldOptions(std::move(columns), row_group_size, std::move(anns));
  if (!sort.empty()) {
    options.sort =
      std::make_shared<const std::vector<irs::SortKey>>(std::move(sort));
  }
  return options;
}

std::unique_ptr<Writer> OpenWriter(const tests::IndexDir& dir,
                                   tests::IndexOptions options) {
  return std::make_unique<Writer>(dir, std::move(options));
}

void WriteValue(irs::SegmentWriter::Batch& doc, irs::field_id id,
                const duckdb::LogicalType& type, const duckdb::Value& value) {
  auto& cw = doc.Columns()->OpenColumn(id, type);
  duckdb::Vector v{type, 1};
  v.SetValue(0, value);
  duckdb::FlatVector::SetSize(v, 1);
  cw.Append(static_cast<uint32_t>(doc.DocId()), v, 1);
}

void RemoveTerms(const Writer& writer, irs::field_id field,
                 std::span<const std::string> terms) {
  if (terms.empty()) {
    return;
  }
  tests::Remove(writer.Dir(),
                tests::Terms{field, {terms.begin(), terms.end()}});
}

int CompareKeyValues(const duckdb::Value& lhs, const duckdb::Value& rhs,
                     const irs::SortKey& key) {
  if (lhs.IsNull() || rhs.IsNull()) {
    if (lhs.IsNull() == rhs.IsNull()) {
      return 0;
    }
    return lhs.IsNull() ==
               (key.null_order == duckdb::OrderByNullType::NULLS_FIRST)
             ? -1
             : 1;
  }
  const int cmp = lhs < rhs ? -1 : (rhs < lhs ? 1 : 0);
  return key.order == duckdb::OrderType::DESCENDING ? -cmp : cmp;
}

std::vector<GeneratedDoc> GenerateDocs(Generator& gen,
                                       const SegmentShape& shape,
                                       size_t& next_id) {
  const auto types = ColumnTypes();
  std::vector<GeneratedDoc> docs;
  docs.reserve(shape.docs);
  for (size_t i = 0; i != shape.docs; ++i) {
    auto& doc = docs.emplace_back();
    doc.key = absl::StrCat("doc-", next_id++);
    doc.text = gen.Text(12);
    if (shape.has_tag && gen.Coin(0.7)) {
      doc.tag = absl::StrCat("tag", gen.Uniform(0, 5));
    }
    if (shape.has_norm_field &&
        (shape.norm_ratio == 1 || gen.Coin(shape.norm_ratio))) {
      doc.normed = gen.Text(30);
    }
    doc.mixed = kWords[gen.Uniform(0, 4)];
    for (const auto c : shape.columns) {
      if (gen.Coin(shape.null_ratio)) {
        doc.values.emplace_back();
        continue;
      }
      doc.values.emplace_back(gen.Value(types[c]));
    }
  }
  return docs;
}

void SortDocs(std::vector<GeneratedDoc>& docs, const SegmentShape& shape,
              const std::vector<irs::SortKey>& spec) {
  std::vector<std::optional<size_t>> slots;
  for (const auto& key : spec) {
    const auto it = std::ranges::find_if(
      shape.columns, [&](size_t c) { return kFirstColumn + c == key.column; });
    slots.push_back(it == shape.columns.end()
                      ? std::nullopt
                      : std::optional<size_t>{it - shape.columns.begin()});
  }
  const auto value = [&](const GeneratedDoc& doc, size_t k) {
    const auto& slot = slots[k];
    return slot && doc.values[*slot] ? *doc.values[*slot] : duckdb::Value{};
  };
  std::ranges::stable_sort(docs, [&](const auto& lhs, const auto& rhs) {
    for (size_t k = 0; k != spec.size(); ++k) {
      const auto cmp = CompareKeyValues(value(lhs, k), value(rhs, k), spec[k]);
      if (cmp != 0) {
        return cmp < 0;
      }
    }
    return false;
  });
}

void InsertDocs(const Writer& writer, const SegmentShape& shape,
                std::span<const GeneratedDoc> docs) {
  const auto types = ColumnTypes();
  {
    auto trx = writer.Session();
    for (const auto& generated : docs) {
      auto doc = trx.Insert();
      tests::StringField id_field{"id", generated.key};
      id_field.id = kIdField;
      tests::InsertField(doc, id_field);
      tests::TextField<std::string> text{"text", generated.text};
      text.id = kTextField;
      tests::InsertField(doc, text);
      if (generated.tag) {
        tests::StringField tag{"tag", *generated.tag};
        tag.id = kTagField;
        tests::InsertField(doc, tag);
      }
      if (generated.normed) {
        tests::TextField<std::string> normed{"normed", *generated.normed, false,
                                             IndexFeatures::Norm};
        normed.id = kNormField;
        tests::InsertField(doc, normed);
      }
      tests::StringField mixed{"mixed", generated.mixed};
      mixed.id = kMixedField;
      mixed.index_features = shape.mixed;
      tests::InsertField(doc, mixed);
      for (size_t slot = 0; slot != shape.columns.size(); ++slot) {
        if (const auto& value = generated.values[slot]) {
          const auto c = shape.columns[slot];
          WriteValue(doc, static_cast<irs::field_id>(kFirstColumn + c),
                     types[c], *value);
        }
      }
    }
    writer.Commit(trx);
  }
}

void WriteSegment(const Writer& writer, Generator& gen,
                  const SegmentShape& shape, size_t& next_id,
                  const std::vector<irs::SortKey>* sort) {
  auto docs = GenerateDocs(gen, shape, next_id);
  std::vector<std::string> keys;
  keys.reserve(docs.size());
  for (const auto& doc : docs) {
    keys.push_back(doc.key);
  }
  if (sort != nullptr) {
    SortDocs(docs, shape, *sort);
  }
  InsertDocs(writer, shape, docs);
  std::vector<std::string> removed;
  for (const auto& key : keys) {
    if (gen.Coin(shape.delete_ratio)) {
      removed.push_back(key);
    }
  }
  RemoveTerms(writer, kIdField, removed);
}

SegmentShape RandomShape(Generator& gen) {
  SegmentShape shape;
  shape.docs = gen.Uniform(1, 400);
  shape.delete_ratio = gen.Coin(0.5) ? 0.0 : gen.Uniform(1, 9) / 10.0;
  shape.null_ratio = gen.Uniform(0, 5) / 10.0;
  for (size_t c = 0; c != ColumnTypes().size(); ++c) {
    if (gen.Coin(0.75)) {
      shape.columns.push_back(c);
    }
  }
  shape.mixed = kMixedFeatures[gen.Uniform(0, std::size(kMixedFeatures) - 1)];
  shape.has_tag = gen.Coin(0.8);
  shape.has_norm_field = gen.Coin(0.8);
  return shape;
}

SegmentShape RandomShape(Generator& gen, uint64_t seed) {
  auto shape = RandomShape(gen);
  shape.norm_ratio = seed % 3 == 0 ? 0.005 : 1;
  return shape;
}

irs::ColumnOptions SketchedColumns(irs::field_id id) {
  return irs::ColumnOptions{.distinct =
                              id == kFirstColumn || id == kFirstColumn + 2
                                ? irs::DistinctStats::Exact
                                : irs::DistinctStats::None};
}

std::vector<const irs::SegmentView*> Segments(const tests::Reader& reader) {
  std::vector<const irs::SegmentView*> out;
  for (const auto& segment : reader) {
    out.push_back(&segment);
  }
  return out;
}

tests::IndexDir MemoryDir() { return tests::IndexDir{TestEnv::MemoryRoot()}; }

SegmentPtr MergeInto(const tests::IndexDir& out,
                     std::span<const irs::SegmentView* const> inputs,
                     const irs::SegmentWriterOptions& options, size_t threads,
                     const irs::MergeProgress& progress,
                     irs::MergeProfile* profile, bool presorted) {
  auto doc_map = irs::MakeMergeDocMap(inputs);
  const MergeSession session{threads};
  return Own(irs::MergeSegments(session.Context(), out.Directory(),
                                irs::NextSegmentId(out.SegmentIds()), doc_map,
                                options, progress, profile, presorted));
}

SegmentPtr MergeInto(duckdb::ClientContext& context, const tests::IndexDir& out,
                     std::span<const irs::SegmentView* const> inputs,
                     const irs::SegmentWriterOptions& options,
                     const irs::MergeProgress& progress) {
  auto doc_map = irs::MakeMergeDocMap(inputs);
  return Own(irs::MergeSegments(context, out.Directory(),
                                irs::NextSegmentId(out.SegmentIds()), doc_map,
                                options, progress));
}

std::shared_ptr<const irs::SegmentView> AllDeleted(
  const irs::SegmentView& segment) {
  irs::DocumentMaskBuilder all;
  all.AddRange(irs::doc_limits::kMin, segment.Docs());
  return std::make_shared<const MaskedView>(
    segment,
    std::make_shared<const irs::DocumentMask>(std::move(all).Finish()));
}

std::shared_ptr<const irs::SegmentView> WithEmptyMask(
  const irs::SegmentView& segment) {
  return std::make_shared<const MaskedView>(
    segment, std::make_shared<const irs::DocumentMask>(
               irs::DocumentMaskBuilder{}.Finish()));
}

PlannedMerge PlanMerge(const tests::IndexDir& out,
                       const irs::SegmentWriterOptions& options) {
  PlannedMerge planned{.id = irs::NextSegmentId(out.SegmentIds()),
                       .options = options};
  planned.tracker = &out.Tracker(irs::FileName(planned.id));
  return planned;
}

SegmentPtr OpenMerged(const tests::IndexDir& out, const PlannedMerge& planned,
                      irs::MergePlan& plan) {
  return Own({.segment = irs::OpenWritten(
                out.Directory(), *planned.tracker, planned.id, plan.Docs(),
                plan.TakeColumns(), plan.TakeInputs(), {})});
}

MaskedSegment::MaskedSegment(uint32_t docs, uint64_t every)
  : irs::WrittenSegment{[&] {
      auto written = tests::MakeSegment(0, docs, docs, 0);
      irs::DocumentMaskBuilder deleted;
      for (uint64_t doc = 0; doc < docs; doc += every) {
        deleted.Add(doc);
      }
      written.deleted =
        std::make_shared<const irs::DocumentMask>(std::move(deleted).Finish());
      return written;
    }()},
    irs::SegmentView{irs::WrittenSegment::View()} {}

WithoutColumnStore::WithoutColumnStore(const irs::SegmentView& source)
  : ColumnlessBase{[&] {
      const auto& base = source.Base();
      const auto& directory = base.Directory();
      auto files = base.Files();
      auto meta = irs::ReadSegment(
        files, irs::OpenSegmentFile(directory.Fs(), directory.Root(), files,
                                    irs::kSegFile));
      meta.columns.clear();
      meta.row_group_starts.clear();
      files.kinds &= ~irs::kColFile;
      files.sizes[irs::KindIndex(irs::kColFile)] = 0;
      return std::make_shared<const irs::Segment>(
        base.Id(), base.Docs(), base.Bytes(),
        std::make_shared<const irs::SegmentReader>(
          directory.Fs(), directory.Root(), files, std::move(meta),
          directory.Hnsw()));
    }()},
    irs::SegmentView{*segment, source.Deleted(), nullptr, 0} {}

}  // namespace tests::merge
