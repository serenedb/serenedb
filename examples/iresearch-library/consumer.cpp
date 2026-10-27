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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_format.h>
#include <s2/s2latlng.h>

#include <array>
#include <cstdio>
#include <cstdlib>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/vector/array_vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/main/connection.hpp>
#include <exception>
#include <filesystem>
#include <iresearch/analysis/geo_tokenizer.hpp>
#include <iresearch/analysis/sql_tokenizer.hpp>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/index_writer.hpp>
#include <iresearch/index/inverter/fields_inverter.hpp>
#include <iresearch/index/segment_list.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/search/ann/collector.hpp>
#include <iresearch/search/ann/shared_floor.hpp>
#include <iresearch/search/detail/column_collector.hpp>
#include <iresearch/search/detail/doc_collector.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/geo_filter.hpp>
#include <iresearch/search/filters/vector_similarity_filter.hpp>
#include <iresearch/search/queries/docs_mask_query.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/search/scorers/vector_similarity_scorer.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/cpu_features.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

namespace {

constexpr irs::field_id kTextField = 1;
constexpr irs::field_id kGeoField = 2;
constexpr irs::field_id kNormColumn = 3;
constexpr irs::field_id kVectorField = 4;

struct Document {
  std::string_view text;
  std::string_view geometry;
  float x;
};

constexpr Document kDocuments[] = {
  {
    .text = "Москва quick brown fox",
    .geometry = R"({"type":"Point","coordinates":[37.6173,55.7558]})",
    .x = 0,
  },
  {
    .text = "Москва brown quick fox brown fox",
    .geometry = R"({"type":"Point","coordinates":[30.3158,59.9391]})",
    .x = 4,
  },
};

void Expect(bool ok, const char* what) {
  if (!ok) {
    throw std::runtime_error{what};
  }
}

void IndexField(const irs::IndexWriter::Document& doc, irs::field_id field,
                irs::IndexFeatures features,
                irs::analysis::Tokenizer& tokenizer, std::string_view text) {
  const duckdb::string_t value{text.data(), static_cast<uint32_t>(text.size())};
  Expect(
    doc.WithTokens(field, irs::StringLayout::kStrings, features, nullptr,
                   [&](irs::FieldInverter& inverter, irs::TokenSink& sink) {
                     inverter.Configure(tokenizer.Traits());
                     Expect(tokenizer.Fill(value, doc.DocId(), sink,
                                           {inverter.Layout()}),
                            "the tokenizer rejected a document");
                   }),
    "could not index a field");
}

void StoreGeometry(const irs::IndexWriter::Document& doc,
                   std::string_view geometry) {
  auto& column =
    doc.GetColWriter()->OpenColumn(kGeoField, duckdb::LogicalType::BLOB);
  duckdb::Vector values{duckdb::LogicalType::BLOB, 1};
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(values)[0] =
    duckdb::StringVector::AddStringOrBlob(values, geometry.data(),
                                          geometry.size());
  duckdb::FlatVector::ValidityMutable(values).SetAllValid(1);
  column.Append(doc.DocId() - irs::doc_limits::min(), values, 1);
}

void StoreVector(const irs::IndexWriter::Document& doc, float x) {
  const auto type = duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, 2);
  auto& column = doc.GetColWriter()->OpenColumn(kVectorField, type);
  duckdb::Vector values{type, 1};
  auto& child = duckdb::ArrayVector::GetChildMutable(values);
  auto* data = duckdb::FlatVector::GetDataMutable<float>(child);
  data[0] = x;
  data[1] = 0;
  duckdb::FlatVector::ValidityMutable(values).SetAllValid(1);
  duckdb::FlatVector::ValidityMutable(child).SetAllValid(2);
  duckdb::FlatVector::SetSize(values, 1);
  column.Append(doc.DocId() - irs::doc_limits::min(), values, 1);
}

irs::CompositeReader BuildIndex(duckdb::DatabaseInstance& db,
                                const std::string& root,
                                irs::analysis::Tokenizer& text,
                                irs::analysis::Tokenizer& geo) {
  irs::IndexWriterOptions options;
  options.norm_column_id = [](irs::field_id) { return kNormColumn; };
  options.column_options = [](irs::field_id id) {
    irs::ColumnOptions column;
    if (id == kVectorField) {
      column.ann_info = irs::AnnInfo{
        .kind = irs::AnnKind::Hnsw,
        .index_id = kVectorField,
        .column_id = kVectorField,
        .d = 2,
        .metric = irs::VectorMetric::L2Sqr,
        .quant = {.kind = irs::VectorQuantization::None},
        .m = 8,
        .ef_construction = 64,
      };
    }
    return column;
  };
  options.anns[kVectorField].push_back(kVectorField);
  const auto reader_options = options.reader_options;

  auto& fs = duckdb::FileSystem::GetFileSystem(db);
  auto writer = irs::IndexWriter::Make(db, fs, root, std::move(options));
  auto batch = writer->GetBatch();
  for (const auto& record : kDocuments) {
    auto doc = batch.Insert();
    IndexField(doc, kTextField,
               irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                 irs::IndexFeatures::Norm,
               text, record.text);
    IndexField(doc, kGeoField, irs::IndexFeatures::None, geo, record.geometry);
    StoreGeometry(doc, record.geometry);
    StoreVector(doc, record.x);
  }

  std::string segments;
  for (const auto& segment : batch.FlushAndFsync()) {
    uint64_t id = 0;
    Expect(irs::ParseSegmentId(segment.meta.name, id),
           "unexpected segment name");
    irs::AppendSegmentList(segments, id, segment.meta.kinds,
                           segment.meta.docs_count);
  }
  const auto list = fs.JoinPath(root, "segments");
  irs::WriteWhole(fs, list, segments, true);
  return irs::OpenSegmentList(
    db, fs, root, irs::ReadWhole<std::string>({}, fs, list), reader_options);
}

void CheckSqlTokenizer(duckdb::DatabaseInstance& db) {
  auto connection = irs::DuckDBEngine::Instance().CreateConnection();
  auto tokenizer = irs::analysis::SqlTokenizer::Make(
    {.expression = "replace(trim(input), '|', '')"}, db.GetSharedObjectCache());
  absl::Cleanup unbind = [&] { tokenizer->Unbind(); };
  tokenizer->Bind(*connection->context);
  irs::ValueAnalyzer analyzer;
  irs::ValueTokens tokens;
  Expect(analyzer.Analyze(*tokenizer, duckdb::string_t{"  |fox|  "}, tokens) &&
           tokens.terms().size() == 1 &&
           tokens.terms()[0] == duckdb::string_t{"fox"},
         "the SQL tokenizer returned wrong terms");
}

void CheckText(const irs::CompositeReader& reader,
               irs::analysis::Tokenizer& tokenizer) {
  auto root = std::make_unique<irs::BooleanFilter>();
  irs::ParserContext context{*root, kTextField, irs::StringLayout::kStrings,
                             tokenizer};
  Expect(irs::ParseQuery(context, "МОСКВА") && root->Valid(),
         "could not parse the text query");
  irs::Filter::ptr filter = std::move(root);
  irs::Optimize(filter, {.scored = true});

  auto scorer = irs::BM25::Make(irs::BM25::Options{});
  std::array<irs::ScoreDoc, 2> hits;
  Expect(irs::ExecuteTopK(reader, *filter, *scorer, hits.size(), false,
                          std::span{hits}) == hits.size(),
         "the text query returned wrong documents");
  Expect(hits[0].doc == irs::doc_limits::min() &&
           hits[0].score > hits[1].score && hits[1].score > 0,
         "BM25 did not rank the shorter document first");
}

void CheckVector(const irs::CompositeReader& reader) {
  irs::ByVectorSimilarity nearest;
  *nearest.mutable_field_id() = kVectorField;
  auto& options = *nearest.mutable_options();
  options.query = {3, 0};
  options.column_id = kVectorField;
  options.ann_id = kVectorField;
  options.metric = irs::VectorMetric::L2Sqr;
  options.quant = irs::VectorQuantization::None;
  options.nprobe = 16;
  options.ef_search = 16;

  auto query = irs::PrepareMasked(nearest, reader[0], {});
  Expect(!!query, "could not prepare the vector query");
  irs::VectorSimilarityScorer scorer;
  irs::ColumnArgsFetcher fetcher;
  auto plan = query->PlanAnn({.scorer = scorer, .fetcher = fetcher, .k = 2});
  Expect(!!plan, "could not plan the vector query");
  irs::ann::SharedFloor floor{2};
  irs::ann::Collector collector{floor, 2};
  plan->Run(collector);
  auto hits = collector.Flush();
  absl::c_sort(hits, [](const auto& lhs, const auto& rhs) {
    return lhs.score > rhs.score;
  });
  Expect(hits.size() == 2 && hits[0].doc == irs::doc_limits::min() + 1 &&
           hits[1].doc == irs::doc_limits::min(),
         "the vector query returned wrong neighbors");
}

void CheckGeo(const irs::CompositeReader& reader,
              irs::analysis::Tokenizer& tokenizer) {
  irs::GeoDistanceFilter nearby;
  *nearby.mutable_field_id() = kGeoField;
  auto& options = *nearby.mutable_options();
  irs::analysis::GeoTokenizer::Cast(tokenizer).prepare(options);
  options.store_field_id = kGeoField;
  options.origin = S2LatLng::FromDegrees(55.7558, 37.6173).ToPoint();
  options.range.max_type = irs::BoundType::Inclusive;
  options.range.max = 1000;

  uint64_t count = 0;
  for (auto& segment : reader) {
    auto query = irs::PrepareMasked(nearby, segment, {});
    Expect(!!query, "could not prepare the geo query");
    if (auto plan = query->PlanCount({})) {
      count += plan->Run(irs::doc_limits::min(), irs::doc_limits::eof());
    }
  }
  Expect(count == 1, "the geo query returned wrong documents");
}

}  // namespace

int main(int, char* argv[]) {
  std::string root =
    (std::filesystem::temp_directory_path() / "iresearch-XXXXXX").string();
  if (!mkdtemp(root.data())) {
    std::perror("mkdtemp");
    return 1;
  }
  absl::Cleanup remove = [&] { std::filesystem::remove_all(root); };
  auto& engine = irs::DuckDBEngine::Instance();
  absl::Cleanup shutdown = [&] {
    engine.CloseDatabases();
    engine.Shutdown();
  };
  try {
    irs::CheckCpuFeatures(argv[0]);
    engine.Initialize();
    irs::InitOptimizeRules();
    CheckSqlTokenizer(engine.instance());

    auto text = irs::analysis::TextTokenizer::Make(
      irs::analysis::TextTokenizer::Options{});
    auto geo = irs::analysis::GeoJsonTokenizer::Make(
      irs::analysis::GeoJsonTokenizer::Options{});
    const auto reader = BuildIndex(engine.instance(), root, *text, *geo);
    CheckText(reader, *text);
    CheckVector(reader);
    CheckGeo(reader, *geo);

    absl::PrintF("SQL tokenizer, text, vector and geo queries passed.\n");
    return 0;
  } catch (const std::exception& e) {
    absl::FPrintF(stderr, "%s\n", e.what());
    return 1;
  }
}
