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

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/to_arrow_schema.hpp"
#include "server/session/connection.hpp"

namespace duckdb::tests {
namespace {

void CheckBuffers(const ArrowSchema& schema, const ArrowArray& array) {
  const std::string_view format = schema.format;
  if (format == "u" || format == "U" || format == "z" || format == "Z") {
    EXPECT_EQ(array.n_buffers, 3) << format;
  }
  if (format == "vu" || format == "vz") {
    EXPECT_GE(array.n_buffers, 3) << format;
  }
  ASSERT_EQ(schema.n_children, array.n_children);
  for (int64_t i = 0; i < schema.n_children; ++i) {
    CheckBuffers(*schema.children[i], *array.children[i]);
  }
  ASSERT_EQ(bool(schema.dictionary), bool(array.dictionary));
  if (schema.dictionary) {
    CheckBuffers(*schema.dictionary, *array.dictionary);
  }
}

struct ArrowRoundtripTest : testing::Test {
  void Execute(std::string_view sql) {
    auto result = connection.Query(sql);
    result->Complete();
    result->ThrowIfError();
  }

  void TearDown() final {
    Execute("RESET arrow_output_version");
    Execute("RESET arrow_large_buffer_size");
    Execute("RESET arrow_lossless_conversion");
  }

  void Export(std::string_view sql) {
    auto result = connection.Query(sql);
    const auto count = result->RowCount();
    result->ThrowIfError();
    input.clear();
    while (auto chunk = result->Fetch()) {
      input.push_back(std::move(chunk));
    }
    ExportChunks(count, IdentifiersToStrings(result->GetNames()));
  }

  template<typename MakeValue>
  void ExportVariants(idx_t count, MakeValue make_value) {
    auto chunk = std::make_unique<DataChunk>();
    const auto type = LogicalType::VARIANT();
    chunk->Initialize(*connection.context, std::array{type});
    for (idx_t row = 0; row < count; ++row) {
      chunk->data[0].SetValue(row, make_value(row).DefaultCastAs(type));
    }
    chunk->SetChildCardinality(count);
    input.clear();
    input.push_back(std::move(chunk));
    ExportChunks(count, {"v"});
    ASSERT_STREQ(schema->children[0]->format, "+s");
    ASSERT_EQ(schema->children[0]->n_children, 2);
  }

  void ExportChunks(idx_t count, const std::vector<std::string>& names) {
    ASSERT_FALSE(input.empty());
    connection.context->RunFunctionInTransaction([&] {
      const auto types = input.front()->GetTypes();
      auto properties = connection.context->GetClientProperties();
      schema.reset();
      ArrowConverter::ToArrowSchema(schema.get(), types, names, properties);
      ArrowAppender appender{
        types, count, properties,
        ArrowTypeExtensionData::GetExtensionTypes(*connection.context, types)};
      for (auto& chunk : input) {
        appender.Append(*chunk, 0, chunk->size(), chunk->size());
      }
      batch.reset();
      batch.arrow_array = appender.Finalize();
    });
    ASSERT_EQ(batch->length, count);
    CheckBuffers(*schema.get(), *batch.get());
  }

  void Check(const ArrowSchema& fields, const ArrowArray& data) {
    ArrowTableSchema table;
    ArrowTableFunction::PopulateArrowTableSchema(*connection.context, table,
                                                 fields);
    ArrowScanLocalState state{std::make_unique<ArrowArrayWrapper>(),
                              *connection.context};
    state.chunk->arrow_array = data;
    state.chunk->arrow_array.release = nullptr;
    DataChunk output;
    output.Initialize(*connection.context, table.GetTypes());
    for (const auto& chunk : input) {
      output.Reset();
      output.SetChildCardinality(chunk->size());
      ArrowTableFunction::ArrowToDuckDB(state, table.GetColumns(), output);
      ASSERT_EQ(output.ColumnCount(), chunk->ColumnCount());
      for (idx_t col = 0; col < chunk->ColumnCount(); ++col) {
        const auto& type = chunk->data[col].GetType();
        auto target = type;
        if (type.id() == LogicalTypeId::ENUM) {
          target = LogicalType::VARCHAR;
        } else if (type.id() == LogicalTypeId::TUPLE) {
          target = LogicalType::STRUCT(TupleType::NamedChildren(type));
        }
        ASSERT_EQ(output.data[col].GetType(), target)
          << col << " expected " << type.ToString() << " got "
          << output.data[col].GetType().ToString();
        if (type.id() == LogicalTypeId::GEOMETRY && GeoType::HasCRS(type)) {
          ASSERT_TRUE(GeoType::HasCRS(output.data[col].GetType()));
          EXPECT_EQ(GeoType::GetCRS(output.data[col].GetType()).GetDefinition(),
                    GeoType::GetCRS(type).GetDefinition());
        }
        for (idx_t row = 0; row < chunk->size(); ++row) {
          auto expected = chunk->GetValue(col, row);
          const auto actual = output.GetValue(col, row);
          if (target != type) {
            expected = expected.DefaultCastAs(target);
          }
          ASSERT_TRUE(Value::NotDistinctFrom(actual, expected))
            << "Column " << col << " row " << state.chunk_offset + row
            << " expected " << expected.ToString() << " got "
            << actual.ToString();
        }
      }
      state.chunk_offset += output.size();
    }
    EXPECT_EQ(state.chunk_offset, data.length);
  }

  void Roundtrip(std::string_view sql) {
    SCOPED_TRACE(sql);
    ASSERT_NO_FATAL_FAILURE(Export(sql));
    Check(*schema.get(), *batch.get());
  }

  Connection connection;
  std::vector<std::unique_ptr<DataChunk>> input;
  ArrowSchemaWrapper schema;
  ArrowArrayWrapper batch;
};

TEST_F(ArrowRoundtripTest, moved_children_outlive_the_record_batch) {
  Export(
    "SELECT 'a', 'this is a long string', 42, true, NULL::INT FROM "
    "range(4096)");
  auto moved = *batch.get();
  std::array<ArrowArrayWrapper, 5> owners;
  std::array<ArrowArray*, 5> children;
  ASSERT_EQ(batch->n_children, owners.size());
  for (size_t i = 0; i < owners.size(); ++i) {
    auto& child = *batch->children[i];
    owners[i].arrow_array = child;
    child.release = nullptr;
    children[i] = owners[i].get();
  }
  batch.reset();
  moved.children = children.data();
  moved.release = nullptr;
  moved.private_data = nullptr;
  const void* validity[] = {nullptr};
  moved.buffers = validity;
  Check(*schema.get(), moved);
}

TEST_F(ArrowRoundtripTest, fixed_binary_widths_parse_as_blob) {
  for (std::string format : {"w:16", "w:1", "w:128"}) {
    const auto type = ArrowType::GetTypeFromFormat(format);
    ASSERT_TRUE(type);
    EXPECT_EQ(type->GetDuckType(), LogicalType::BLOB);
  }
}

TEST_F(ArrowRoundtripTest, binary_views_match_declared_layout) {
  Execute("SET arrow_output_version = '1.4'");
  Roundtrip(
    "SELECT (2**100 + i)::BIGNUM AS n, ('blob_' || i)::BLOB AS b FROM range(5) "
    "t(i)");
  EXPECT_STREQ(schema->children[0]->format, "vz");
  EXPECT_STREQ(schema->children[1]->format, "vz");
  Export(
    "SELECT '550e8400-e29b-41d4-a716-446655440000'::UUID AS id, 42::UHUGEINT "
    "AS n");
  EXPECT_STREQ(schema->children[0]->format, "u");
  EXPECT_STREQ(schema->children[1]->format, "d:38,0");
  Execute("SET arrow_lossless_conversion = true");
  Roundtrip(
    "SELECT x::BIT AS b FROM (VALUES ('1010'), ('111'), ('0'), ('110011')) "
    "t(x)");
  EXPECT_STREQ(schema->children[0]->format, "vz");
  Execute("SET arrow_output_version = '1.5'");
  Roundtrip(
    "SELECT ('POINT(' || i || ' ' || (i + 1) || ')')::GEOMETRY AS g FROM "
    "range(5) t(i)");
  EXPECT_STREQ(schema->children[0]->format, "vz");
}

TEST_F(ArrowRoundtripTest, enum_dictionary_uses_regular_strings) {
  for (auto setting : {"SET arrow_output_version = '1.5'",
                       "SET arrow_large_buffer_size = true"}) {
    Execute(setting);
    Roundtrip(
      "SELECT x::ENUM('happy', 'sad', 'angry') AS mood "
      "FROM (VALUES ('happy'), ('sad'), ('angry'), ('happy')) t(x)");
    ASSERT_TRUE(schema->children[0]->dictionary);
    EXPECT_STREQ(schema->children[0]->dictionary->format, "u");
    Execute("RESET arrow_output_version");
  }
}

TEST_F(ArrowRoundtripTest, geometry_coordinate_system) {
  Roundtrip("SELECT 'POINT(1 2)'::GEOMETRY('OGC:CRS84') AS g");
  Roundtrip(
    R"(SELECT 'POINT(1 2)'::GEOMETRY('{"type":"GeographicCRS","name":"custom","id":{"authority":"X","code":7},
    "bbox":{"south_latitude":-90.5,"west_longitude":-180,"north_latitude":90},
    "axis":[{"name":"lon"},{"name":"lat"}],"deprecated":false,"remarks":null}') AS g)");
}

TEST_F(ArrowRoundtripTest, strings_and_blobs_of_every_length) {
  for (auto setting : {"SET arrow_large_buffer_size = false",
                       "SET arrow_large_buffer_size = true",
                       "SET arrow_output_version = '1.4'"}) {
    Execute(setting);
    Roundtrip(
      "SELECT s, s::BLOB AS b FROM (SELECT CASE WHEN i % 7 = 3 THEN NULL ELSE "
      "left(repeat(md5(i::VARCHAR), 10), i % 300) END AS s FROM range(5000) "
      "t(i)) t");
  }
}

TEST_F(ArrowRoundtripTest, lossless_types_across_batches) {
  Execute("SET arrow_lossless_conversion = true");
  Roundtrip("SELECT * FROM test_all_types()");
  for (auto setting : {"SET arrow_large_buffer_size = false",
                       "SET arrow_large_buffer_size = true"}) {
    Execute(setting);
    Roundtrip(
      "SELECT 'bla' AS s, 'bla'::BLOB AS b, "
      "'3d038406-6275-4aae-bec1-1235ccdeaade'::UUID AS id FROM range(10000)");
    Roundtrip(R"(SELECT '170141183460469231731687303715884105727'::HUGEINT AS h,
      '170141183460469231731687303715884105727'::UHUGEINT AS u, '0101011'::BIT AS b,
      '02:30:00+04'::TIMETZ AS t, 85070591730234614260976917445211069672::BIGNUM AS n,
      '{"name":"Pedro", "age":28, "car":"VW Fox"}'::JSON AS j FROM range(5))");
  }
}

TEST_F(ArrowRoundtripTest, variant_schema_and_binary_layouts) {
  const auto check_layout = [&](const char* format) {
    ASSERT_NO_FATAL_FAILURE(ExportVariants(100, [](idx_t i) {
      return i % 2 == 0 ? Value{LogicalType::VARIANT()}
                        : Value::STRUCT({{"a", Value::BIGINT(i)}});
    }));
    Check(*schema.get(), *batch.get());
    const auto& field = *schema->children[0];
    const auto& column = *batch->children[0];
    ASSERT_STREQ(field.format, "+s");
    ASSERT_EQ(field.n_children, 2);
    EXPECT_STREQ(field.children[0]->name, "metadata");
    EXPECT_STREQ(field.children[1]->name, "value");
    EXPECT_EQ(field.children[0]->flags & ARROW_FLAG_NULLABLE, 0);
    EXPECT_NE(field.children[1]->flags & ARROW_FLAG_NULLABLE, 0);
    EXPECT_STREQ(field.children[0]->format, format);
    EXPECT_STREQ(field.children[1]->format, format);
    EXPECT_EQ(column.null_count, 50);
    EXPECT_EQ(column.children[0]->null_count, 0);
  };
  check_layout("z");
  Execute("SET arrow_large_buffer_size = true");
  check_layout("Z");
  Execute("RESET arrow_large_buffer_size");
  Execute("SET arrow_output_version = '1.4'");
  check_layout("vz");
}

TEST_F(ArrowRoundtripTest, variant_fields_resolved_by_name) {
  ASSERT_NO_FATAL_FAILURE(ExportVariants(50, [](idx_t i) {
    return i % 3 == 0 ? Value{LogicalType::VARIANT()}
                      : Value::STRUCT({{"a", Value::BIGINT(i)}});
  }));
  Check(*schema.get(), *batch.get());
  auto& field = *schema->children[0];
  auto& data = *batch->children[0];
  std::swap(field.children[0], field.children[1]);
  std::swap(data.children[0], data.children[1]);
  Check(*schema.get(), *batch.get());
}

TEST_F(ArrowRoundtripTest, variant_rejects_unsupported_storage) {
  ASSERT_NO_FATAL_FAILURE(
    ExportVariants(1, [](idx_t) { return Value::INTEGER(42); }));
  auto field = *schema->children[0];
  auto extra = *field.children[1];
  extra.name = "typed_value";
  ArrowSchema* children[] = {field.children[0], field.children[1], &extra};
  field.children = children;
  const auto expect_error = [&](std::string_view message) {
    try {
      ArrowType::GetArrowLogicalType(*connection.context, field);
      FAIL() << "Expected " << message;
    } catch (const std::exception& e) {
      EXPECT_TRUE(std::string_view{e.what()}.contains(message)) << e.what();
    }
  };
  field.n_children = 3;
  expect_error("shredded");
  field.n_children = 2;
  children[1] = &extra;
  expect_error("shredded");
  extra.name = "sidecar";
  expect_error("unexpected or duplicate field");
  field.format = "+us:0,1";
  expect_error("must have a struct storage type");
}

TEST_F(ArrowRoundtripTest, variant_with_encoded_metadata) {
  ASSERT_NO_FATAL_FAILURE(
    ExportVariants(5, [](idx_t i) { return Value::BIGINT(i + 1); }));
  auto fields = *schema.get();
  auto root = *batch.get();
  auto field = *fields.children[0];
  auto data = *root.children[0];
  ArrowSchema* columns[] = {&field};
  ArrowArray* arrays[] = {&data};
  fields.children = columns;
  root.children = arrays;

  auto metadata = *field.children[0];
  auto values = *data.children[0];
  values.length = 1;
  ArrowSchema encoded{
    .format = "c", .name = "metadata", .dictionary = &metadata};
  const int8_t indices[5] = {};
  const void* index_buffers[] = {nullptr, indices};
  ArrowArray encoded_data{.length = 5,
                          .n_buffers = 2,
                          .buffers = index_buffers,
                          .dictionary = &values};
  ArrowSchema* children[] = {&encoded, field.children[1]};
  ArrowArray* nested[] = {&encoded_data, data.children[1]};
  field.children = children;
  data.children = nested;
  Check(fields, root);

  ArrowSchema ends{.format = "i", .name = "run_ends"};
  metadata.name = "values";
  ArrowSchema* run_fields[] = {&ends, &metadata};
  encoded = {.format = "+r",
             .name = "metadata",
             .n_children = 2,
             .children = run_fields};
  const int32_t end = 5;
  const void* end_buffers[] = {nullptr, &end};
  ArrowArray run_end{.length = 1, .n_buffers = 2, .buffers = end_buffers};
  ArrowArray* run_arrays[] = {&run_end, &values};
  encoded_data = {.length = 5, .n_children = 2, .children = run_arrays};
  Check(fields, root);
}

}  // namespace
}  // namespace duckdb::tests
