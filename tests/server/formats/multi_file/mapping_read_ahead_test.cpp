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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/async_result.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/multi_file/base_file_reader.hpp"
#include "server/formats/multi_file/column_mapper.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/scan_read_ahead.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/planner/operator/get.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/engine_context.hpp"

namespace duckdb {
namespace {

class MappingReader final : public BaseFileReader {
 public:
  MappingReader() : BaseFileReader{OpenFileInfo{"mapping-test"}} {}
  bool TryInitializeScan(ClientContext&, GlobalTableFunctionState&,
                         LocalTableFunctionState&) final {
    throw InternalException("Mapping does not scan");
  }
  AsyncResult Scan(ClientContext&, GlobalTableFunctionState&,
                   LocalTableFunctionState&, DataChunk&,
                   optional_ptr<const InterruptState>) final {
    throw InternalException("Mapping does not scan");
  }
  std::string GetReaderType() const final { return "mapping test"; }
};

MultiFileColumnDefinition Field(const char* name, const LogicalType& type,
                                int32_t id) {
  MultiFileColumnDefinition result{name, type};
  result.identifier = Value::INTEGER(id);
  return result;
}

class FieldMappingTest : public ::testing::Test {
 protected:
  Connection con;
  std::shared_ptr<MappingReader> reader = std::make_shared<MappingReader>();
  MultiFileReaderData data{reader};
  MultiFileReader multi;
  SimpleMultiFileList files{{OpenFileInfo{"mapping-test"}}};
  std::vector<MultiFileColumnDefinition> columns{
    Field("required_field", LogicalType::INTEGER, 42)};
  std::vector<ColumnIndex> indexes{ColumnIndex{0}};
  virtual_column_map_t virtuals;

  void SetUp() final { sdb::test::BeginStatement(*con.context); }
  void TearDown() final {
    con.Rollback();
    con.Query("SELECT 42")->ThrowIfError();
  }

  ReaderInitializeType Map() {
    MultiFileColumnMapper mapper{*con.context, multi,   data,  columns,
                                 indexes,      nullptr, files, virtuals};
    return mapper.CreateMapping(MultiFileColumnMappingMode::BY_FIELD_ID);
  }

  void ExpectMissing() {
    try {
      Map();
      FAIL() << "expected missing field error";
    } catch (const InvalidInputException& error) {
      EXPECT_TRUE(std::string_view{error.what()}.contains(
        "(field id 42) is missing from the file schema and has no default "
        "expression"))
        << error.what();
    }
  }
};

TEST_F(FieldMappingTest, MissingWithoutDefault) { ExpectMissing(); }

TEST_F(FieldMappingTest, MatchingIdentifierIgnoresRenamedField) {
  reader->columns.push_back(Field("file_field", LogicalType::INTEGER, 42));
  EXPECT_EQ(Map(), ReaderInitializeType::INITIALIZED);
  EXPECT_EQ(reader->column_ids.size(), 1);
}

TEST_F(FieldMappingTest, ExplicitNullAndNonNullDefaults) {
  for (const auto& value : {Value{LogicalType::INTEGER}, Value::INTEGER(7)}) {
    columns[0].default_expression = ConstantExpression::FromValue(value);
    data.expressions.clear();
    EXPECT_EQ(Map(), ReaderInitializeType::INITIALIZED);
    ASSERT_EQ(data.expressions.size(), 1);
    const auto actual =
      ExpressionExecutor::EvaluateScalar(*con.context, *data.expressions[0]);
    EXPECT_EQ(actual.type(), value.type());
    EXPECT_TRUE(Value::NotDistinctFrom(actual, value));
  }
}

TEST_F(FieldMappingTest, MissingMapKeyWithoutDefault) {
  const auto type =
    LogicalType::MAP(LogicalType::INTEGER, LogicalType::INTEGER);
  columns[0] = Field("m", type, 1);
  columns[0].children.push_back(Field("key", LogicalType::INTEGER, 42));
  columns[0].children.push_back(Field("value", LogicalType::INTEGER, 43));
  auto local = Field("m", type, 1);
  MultiFileColumnDefinition pair{"key_value", ListType::GetChildType(type)};
  pair.children.push_back(Field("key", LogicalType::INTEGER, 99));
  pair.children.push_back(Field("value", LogicalType::INTEGER, 43));
  local.children.push_back(pair);
  reader->columns.push_back(local);
  ExpectMissing();
}

class ReadAheadScanTest : public TestBase {};

TEST_F(ReadAheadScanTest, AbandonPartlyReadParquetAndOpenANewQuery) {
  const auto path = (test_dir() / "scan.parquet").string();
  Connection con;
  con
    .Query(absl::StrCat("COPY (SELECT i FROM range(500000) t(i)) TO '", path,
                        "' (FORMAT parquet, ROW_GROUP_SIZE 2048)"))
    ->ThrowIfError();
  con.Query("SET threads=4")->ThrowIfError();
  con.Query("SET read_ahead_depth=1")->ThrowIfError();
  con.Query("SET max_streaming_buffer_size='64KB'")->ThrowIfError();
  for (const auto* schema : {"",
                             ", schema=map{'i': {'name':'i', 'type':'BIGINT', "
                             "'default_value':NULL}}"}) {
    const auto query =
      absl::StrCat("SELECT i FROM read_parquet('", path, "'", schema, ")");
    auto plan = con.context->ExtractPlan(query);
    auto* op = plan.get();
    while (op->type != LogicalOperatorType::LOGICAL_GET) {
      ASSERT_EQ(op->children.size(), 1);
      op = op->children[0].get();
    }
    const auto& bind =
      downCast<MultiFileBindData>(*downCast<LogicalGet>(*op).bind_data);
    if (*schema) {
      const auto& table = downCast<TableFunctionMultiFileData>(*bind.bind_data);
      EXPECT_FALSE(table.options.schema_bind_data);
      EXPECT_TRUE(bind.union_readers.empty());
    }
    EXPECT_TRUE(bind.interface->SupportsReadAhead(bind));
    {
      QueryResultStream stream{con.Submit(query)};
      auto first = stream.Fetch();
      ASSERT_TRUE(first);
      EXPECT_GT(first->size(), 0);
      EXPECT_LT(first->size(), 500000);
    }
    con.Query("SELECT 42")->ThrowIfError();
    auto result = con.Query(query);
    result->ThrowIfError();
    EXPECT_EQ(result->RowCount(), 500000);
  }
}

TEST_F(ReadAheadScanTest, CancelledOpenSettlesWithoutRunning) {
  Connection con;
  std::atomic<int> opened{0};
  std::atomic<int> settled{0};
  {
    ScanReadAhead ahead{*con.context, 1, 0, nullptr};
    ahead.PushError(ErrorData{"injected read-ahead error"});
    ahead.ScheduleFileOpen([&] { ++opened; }, [&] { ++settled; });
  }
  EXPECT_EQ(opened.load(), 0);
  EXPECT_EQ(settled.load(), 1);
}

}  // namespace
}  // namespace duckdb
