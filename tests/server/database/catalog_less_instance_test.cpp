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

#include <absl/strings/match.h>

#include "iresearch/index/merge/doc_map.hpp"
#include "server/storage/merge_executor.hpp"
#include "server/database/config.hpp"
#include "server/session/connection.hpp"
#include "server/database/database.hpp"
#include <string_view>

#include "tests/server/database_dir.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

void CommitTerm(const tests::IndexDir& dir, const tests::IndexOptions& options,
                std::string_view term) {
  auto session = dir.Session(options);
  auto doc = session.Insert();
  tests::StringField field{"term", term};
  field.id = 1;
  tests::InsertField(doc, field);
  dir.Commit(session);
}

}  // namespace

TEST(CatalogLessInstance, RunsNoSql) {
  duckdb::DBConfig config;
  auto db = duckdb::DuckDB::CreateEmpty(&config);
  duckdb::Connection connection{*db};
  auto result = connection.Query("SELECT 1");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(result->GetError(),
                                "this instance has no catalog: it runs no SQL"))
    << result->GetError();
}

TEST(CatalogLessInstance, MergesSegments) {
  duckdb::DBConfig config;
  auto db = duckdb::DuckDB::CreateEmpty(&config);
  duckdb::Connection connection{*db};
  const auto dir = sdb::test::DatabaseDir(*db->instance, TestEnv::MemoryRoot());
  const tests::IndexOptions options;
  CommitTerm(dir, options, "first");
  CommitTerm(dir, options, "second");
  const auto inputs = dir.Read();
  ASSERT_EQ(2, inputs.size());
  auto doc_map = irs::MakeMergeDocMap(inputs.Segments());
  const auto merged = irs::RunningMerge{*connection.context, dir.Directory(),
                                        irs::NextSegmentId(dir.SegmentIds()),
                                        doc_map, options.Writer()}
                        .Finish();
  ASSERT_TRUE(merged && merged->segment);
  EXPECT_EQ(2, merged->segment->Docs());
}
