////////////////////////////////////////////////////////////////////////////////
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

#include <atomic>
#include <iostream>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/common/memory_file_system.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/index/inverter/fields_inverter.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/parser/query_parser.hpp>
#include <iresearch/search/detail/doc_collector.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace {

constexpr irs::field_id kText = 1;
constexpr irs::field_id kNorm = 2;

constexpr std::string_view kDocuments[] = {
  "the quick brown fox jumps over the lazy dog",
  "a fast brown dog outpaces a quick fox",
  "nothing about animals here",
};

}  // namespace

int main() {
  irs::DuckDBEngine::Instance().Initialize();
  irs::InitOptimizeRules();
  auto& database = irs::DuckDBEngine::Instance().instance();

  duckdb::MemoryFileSystem fs;
  std::atomic_uint64_t ids{0};
  const auto scorer = irs::BM25::Make(irs::BM25::Options{});
  irs::SegmentSession session{
    std::make_shared<const irs::SegmentDirectory>(
      database, fs, "memory://index", std::make_shared<irs::ReleasedSegments>(),
      std::make_shared<irs::HnswBases>(), false),
    {.scorer = scorer.get()},
    ids,
    {}};
  session.SetFieldOptions(std::make_shared<const irs::FunctionFieldOptions>(
    irs::ColumnOptionsProvider{}, [](irs::field_id) { return kNorm; },
    DEFAULT_ROW_GROUP_SIZE, irs::AnnFieldsByColumn{}));

  const auto tokenizer = irs::analysis::TextTokenizer::Make(
    irs::analysis::TextTokenizer::Options{},
    {.input = duckdb::LogicalTypeId::VARCHAR,
     .cache = database.GetSharedObjectCache()});

  for (const auto text : kDocuments) {
    const duckdb::string_t value{text};
    auto doc = session.Insert();
    doc.WithTokens(
      kText, irs::StringLayout::kStrings,
      irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
        irs::IndexFeatures::Norm,
      nullptr, [&](irs::FieldInverter& inverter, irs::TokenSink& sink) {
        inverter.Configure(tokenizer->Traits());
        tokenizer->Fill(value, doc.DocId(), sink, {inverter.Layout()});
      });
  }

  std::vector<irs::SegmentView> views;
  const auto written = session.Flush(true);
  for (const auto& entry : written) {
    views.emplace_back(*entry.segment, nullptr, nullptr, 0);
  }

  auto root = std::make_unique<irs::BooleanFilter>();
  irs::ParserContext context{*root, kText, irs::StringLayout::kStrings,
                             *tokenizer};
  if (!irs::ParseQuery(context, "+quick +fox \"brown dog\"~2")) {
    std::cerr << context.error_message << '\n';
    return 1;
  }
  irs::Filter::ptr filter = std::move(root);
  irs::Optimize(filter, {.scored = true});

  std::vector<irs::ScoreDoc> hits(10);
  const auto total =
    irs::ExecuteTopK(views, *filter, *scorer, hits.size(), true, hits);
  for (uint64_t i = 0; i < total && i < hits.size(); ++i) {
    std::cout << "doc " << hits[i].doc - irs::doc_limits::min() << " score "
              << hits[i].score << '\n';
  }
  return 0;
}
