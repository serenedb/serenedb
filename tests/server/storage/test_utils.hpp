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

#pragma once

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include "iresearch/analysis/keyword_tokenizer.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/database/engine.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "server/database/runtime.hpp"
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "server/catalog/entry/tokenizer.hpp"
#include "server/catalog/column_id.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "tests/server/database_dir.hpp"
#include "tests/server/engine_context.hpp"
#include "server/storage/store_version.hpp"

namespace sdb::test {

inline constexpr connector::ColumnId kValueColumn{1};

inline duckdb::DatabaseInstance& EngineDb() { return irs::Runtime::Get().Db(); }

inline catalog::ColumnTokenizer KeywordTokenizer(irs::field_id) {
  static auto gTokenizer = std::make_shared<catalog::Tokenizer>(
    search::Features{}, irs::analysis::TokenizerOptions{
                          .config = irs::KeywordTokenizer::Options{}});
  return {.analyzer = irs::analysis::TokenizerPool::Acquire(
            gTokenizer->Bind(EngineContext(), duckdb::LogicalType::VARCHAR),
            EngineContext()),
          .features = irs::IndexFeatures::None};
}

inline void WriteValues(
  irs::SegmentSession& trx, std::span<const int64_t> values,
  const duckdb::Vector* pk = nullptr,
  catalog::PkColumnKind pk_kind = catalog::PkColumnKind::None) {
  connector::DuckDBSearchSinkInsertWriter sink{
    trx, KeywordTokenizer, std::array<connector::ColumnId, 1>{kValueColumn},
    connector::NoEntryInfoProvider(), pk_kind};
  duckdb::Vector column{duckdb::LogicalType::BIGINT, values.size()};
  std::ranges::copy(values,
                    duckdb::FlatVector::GetDataMutable<int64_t>(column));
  sink.Init(values.size(), pk);
  sink.SwitchColumn(
    connector::ColumnDescriptor{kValueColumn, duckdb::LogicalType::BIGINT},
    column, values.size());
  sink.Finish();
}

inline std::shared_ptr<const search::StoreVersion> VersionOf(
  std::span<const irs::WrittenSegment> segments,
  const search::StoreVersion* prev = nullptr) {
  auto version = std::make_shared<search::StoreVersion>();
  for (const auto& written : segments) {
    version->entries.push_back(
      std::make_shared<const search::StoreEntry>(search::StoreEntry{
        .segment = written.segment, .deleted = written.deleted}));
  }
  version->Seal(prev);
  return version;
}

inline std::shared_ptr<const search::StoreVersion> VersionOf(
  const ::tests::Reader& reader) {
  return VersionOf(reader.Written());
}

inline uint32_t IndexOf(std::span<const irs::SegmentView> snapshot,
                        uint64_t id) {
  for (uint32_t index = 0; index != snapshot.size(); ++index) {
    if (snapshot[index].Id() == id) {
      return index;
    }
  }
  ADD_FAILURE() << "no segment " << id;
  return 0;
}

inline std::string MemoryRoot(std::string_view name) {
  static constinit std::atomic<uint64_t> gNext{0};
  return absl::StrCat("memory://", name, "/",
                      gNext.fetch_add(1, std::memory_order_relaxed));
}

inline std::vector<std::pair<uint64_t, irs::doc_id_t>> RemovedDocs(
  const irs::DocRemoval& removal) {
  std::vector<std::pair<uint64_t, irs::doc_id_t>> docs;
  for (const auto& group : removal.groups) {
    irs::DocumentMask::Cursor cursor{group.docs};
    std::array<irs::doc_id_t, 64> batch;
    while (const auto count = cursor.Read(batch)) {
      for (const auto doc : std::span{batch}.first(count)) {
        docs.emplace_back(group.segment, doc);
      }
    }
  }
  return docs;
}

struct OneRowIndex {
  ::tests::IndexDir dir =
    DatabaseDir(EngineDb(), MemoryRoot("one_row_segments"));
  ::tests::Reader reader = [this] {
    for (int64_t value = 0; value != 8; ++value) {
      auto session = dir.Session();
      WriteValues(session, std::array{value});
      dir.Commit(session);
    }
    return dir.Read();
  }();
};

inline std::unique_ptr<OneRowIndex> gOneRowIndex;

inline const ::tests::Reader& OneRowSegments() { return gOneRowIndex->reader; }

class OneRowSegmentsTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    gOneRowIndex = std::make_unique<OneRowIndex>();
  }
  static void TearDownTestSuite() { gOneRowIndex.reset(); }
};

}  // namespace sdb::test
