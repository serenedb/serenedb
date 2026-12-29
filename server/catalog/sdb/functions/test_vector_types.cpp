////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>

#include <map>
#include <span>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"

namespace duckdb {

// FLAT, CONSTANT, DICTIONARY, SEQUENCE
struct TestVectorBindData : public TableFunctionData {
  std::vector<LogicalType> types;
  bool all_flat = false;
};

struct TestVectorTypesData : public GlobalTableFunctionState {
  TestVectorTypesData() : offset(0) {}

  std::vector<std::unique_ptr<DataChunk>> entries;
  std::atomic<idx_t> offset;
};

struct TestVectorInfo {
  TestVectorInfo(std::span<const LogicalType> types,
                 const std::map<LogicalTypeId, TestType>& test_type_map,
                 std::vector<std::unique_ptr<DataChunk>>& entries)
    : types(types), test_type_map(test_type_map), entries(entries) {}

  std::span<const LogicalType> types;
  const std::map<LogicalTypeId, TestType>& test_type_map;
  std::vector<std::unique_ptr<DataChunk>>& entries;
};

struct TestGeneratedValues {
 public:
  void AddColumn(std::vector<Value> values) {
    if (!column_values.empty() && column_values[0].size() != values.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Size mismatch when adding a column to TestGeneratedValues"));
    }
    column_values.push_back(std::move(values));
  }

  const Value& GetValue(idx_t row, idx_t column) const {
    return column_values[column][row];
  }

  idx_t Rows() const {
    return column_values.empty() ? 0 : column_values[0].size();
  }

  idx_t Columns() const { return column_values.size(); }

 private:
  std::vector<std::vector<Value>> column_values;
};

struct TestVectorFlat {
  static constexpr const idx_t TEST_VECTOR_CARDINALITY = 3;

  static std::vector<Value> GenerateValues(TestVectorInfo& info,
                                           const LogicalType& type) {
    std::vector<Value> result;
    switch (type.InternalType()) {
      case PhysicalType::STRUCT: {
        std::vector<child_list_t<Value>> struct_children;
        auto& child_types = StructType::GetChildTypes(type);

        struct_children.resize(TEST_VECTOR_CARDINALITY);
        for (auto& child_type : child_types) {
          auto child_values = GenerateValues(info, child_type.second);

          for (idx_t i = 0; i < child_values.size(); i++) {
            struct_children[i].push_back(
              std::make_pair(child_type.first, std::move(child_values[i])));
          }
        }
        for (auto& struct_child : struct_children) {
          result.push_back(Value::STRUCT(std::move(struct_child)));
        }
        break;
      }
      case PhysicalType::LIST: {
        if (type.id() == LogicalTypeId::MAP) {
          auto& child_type = ListType::GetChildType(type);
          auto child_values = GenerateValues(info, child_type);
          result.push_back(Value::MAP(child_type, {child_values[0]}));
          result.push_back(Value(type));
          result.push_back(Value::MAP(child_type, {child_values[1]}));
          break;
        }
        auto& child_type = ListType::GetChildType(type);
        auto child_values = GenerateValues(info, child_type);

        result.push_back(
          Value::LIST(child_type, {child_values[0], child_values[1]}));
        result.push_back(Value::LIST(child_type, {}));
        result.push_back(Value::LIST(child_type, {child_values[2]}));
        break;
      }
      default: {
        auto entry = info.test_type_map.find(type.id());
        if (entry == info.test_type_map.end() || entry->second.type != type) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("Unimplemented type for test_vector_types ",
                                  type.ToString()));
        }
        result.push_back(entry->second.min_value);
        result.push_back(entry->second.max_value);
        result.emplace_back(type);
        break;
      }
    }
    return result;
  }

  static TestGeneratedValues GenerateValues(TestVectorInfo& info) {
    // generate the values for each column
    TestGeneratedValues generated_values;
    for (auto& type : info.types) {
      generated_values.AddColumn(GenerateValues(info, type));
    }
    return generated_values;
  }

  static void Generate(TestVectorInfo& info) {
    auto result_values = GenerateValues(info);
    for (idx_t cur_row = 0; cur_row < result_values.Rows();
         cur_row += STANDARD_VECTOR_SIZE) {
      auto result = std::make_unique<DataChunk>();
      result->Initialize(Allocator::DefaultAllocator(), info.types);
      auto cardinality =
        std::min<idx_t>(STANDARD_VECTOR_SIZE, result_values.Rows() - cur_row);
      for (idx_t c = 0; c < info.types.size(); c++) {
        for (idx_t i = 0; i < cardinality; i++) {
          result->data[c].Append(result_values.GetValue(cur_row + i, c));
        }
      }
      info.entries.push_back(std::move(result));
    }
  }
};

struct TestVectorConstant {
  static void Generate(TestVectorInfo& info) {
    auto values = TestVectorFlat::GenerateValues(info);
    for (idx_t cur_row = 0; cur_row < TestVectorFlat::TEST_VECTOR_CARDINALITY;
         cur_row += STANDARD_VECTOR_SIZE) {
      auto result = std::make_unique<DataChunk>();
      result->Initialize(Allocator::DefaultAllocator(), info.types);
      auto cardinality =
        std::min<idx_t>(STANDARD_VECTOR_SIZE,
                        TestVectorFlat::TEST_VECTOR_CARDINALITY - cur_row);
      for (idx_t c = 0; c < info.types.size(); c++) {
        result->data[c].Reference(values.GetValue(0, c), count_t(cardinality));
      }

      info.entries.push_back(std::move(result));
    }
  }
};

struct TestVectorSequence {
  static void GenerateVector(TestVectorInfo& info, const LogicalType& type,
                             Vector& result) {
    D_ASSERT(type == result.GetType());
    switch (type.id()) {
      case LogicalTypeId::TINYINT:
      case LogicalTypeId::SMALLINT:
      case LogicalTypeId::INTEGER:
      case LogicalTypeId::BIGINT:
      case LogicalTypeId::UTINYINT:
      case LogicalTypeId::USMALLINT:
      case LogicalTypeId::UINTEGER:
      case LogicalTypeId::UBIGINT:
        result.Sequence(3, 2, 3);
#if STANDARD_VECTOR_SIZE <= 2
        result.Flatten();
#endif
        return;
      default:
        break;
    }
    switch (type.InternalType()) {
      case PhysicalType::STRUCT: {
        auto& child_entries = StructVector::GetEntries(result);
        for (auto& child_entry : child_entries) {
          GenerateVector(info, child_entry.GetType(), child_entry);
        }
        break;
      }
      case PhysicalType::LIST: {
        D_ASSERT(type.id() != LogicalTypeId::MAP);
        auto data = FlatVector::Writer<list_entry_t>(result, 3);
        data.WriteValue(list_entry_t(0, 2));
        data.WriteValue(list_entry_t(2, 0));
        data.WriteValue(list_entry_t(2, 1));

        GenerateVector(info, ListType::GetChildType(type),
                       ListVector::GetChildMutable(result));
        ListVector::SetListSize(result, 3);
        break;
      }
      default: {
        auto entry = info.test_type_map.find(type.id());
        if (entry == info.test_type_map.end()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("Unimplemented type for test_vector_types ",
                                  type.ToString()));
        }
        result.Append(entry->second.min_value);
        result.Append(entry->second.max_value);
        result.Append(Value(type));
        break;
      }
    }
  }

  static void Generate(TestVectorInfo& info) {
    static constexpr const idx_t SEQ_CARDINALITY = 3;

    auto result = std::make_unique<DataChunk>();
    result->Initialize(Allocator::DefaultAllocator(), info.types,
                       std::max<idx_t>(SEQ_CARDINALITY, STANDARD_VECTOR_SIZE));

    for (idx_t c = 0; c < info.types.size(); c++) {
      if (info.types[c].id() == LogicalTypeId::MAP) {
        // FIXME: we don't support MAP in the TestVectorSequence
        return;
      }
      GenerateVector(info, info.types[c], result->data[c]);
    }
    result->SetChildCardinality(SEQ_CARDINALITY);
#if STANDARD_VECTOR_SIZE > 2
    info.entries.push_back(std::move(result));
#else
    // vsize = 2, split into two smaller data chunks
    for (idx_t offset = 0; offset < SEQ_CARDINALITY;
         offset += STANDARD_VECTOR_SIZE) {
      auto new_result = std::make_unique<DataChunk>();
      new_result->Initialize(Allocator::DefaultAllocator(), info.types);

      idx_t copy_count =
        std::min<idx_t>(STANDARD_VECTOR_SIZE, SEQ_CARDINALITY - offset);
      result->Copy(*new_result, *FlatVector::IncrementalSelectionVector(),
                   offset + copy_count, offset);

      info.entries.push_back(std::move(new_result));
    }
#endif
  }
};

struct TestVectorDictionary {
  static void Generate(TestVectorInfo& info) {
    idx_t current_chunk = info.entries.size();

    irs::containers::FlatHashSet<idx_t> slice_entries{1, 2};

    TestVectorFlat::Generate(info);
    idx_t current_idx = 0;
    for (idx_t i = current_chunk; i < info.entries.size(); i++) {
      auto& chunk = *info.entries[i];
      SelectionVector sel(STANDARD_VECTOR_SIZE);
      idx_t sel_idx = 0;
      for (idx_t k = 0; k < chunk.size(); k++) {
        if (slice_entries.count(current_idx + k) > 0) {
          sel.set_index(sel_idx++, k);
        }
      }
      chunk.Slice(sel, sel_idx);
      current_idx += chunk.size();
    }
  }
};

static std::unique_ptr<FunctionData> TestVectorTypesBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto result = std::make_unique<TestVectorBindData>();
  for (idx_t i = 0; i < input.inputs.size(); i++) {
    auto& input_val = input.inputs[i];
    if (TypeVisitor::Contains(input_val.type(), LogicalTypeId::VARIANT)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented type for test_vector_types"));
    }

    names.emplace_back(i > 0 ? absl::StrCat("test_vector", i + 1)
                             : "test_vector");
    return_types.push_back(input_val.type());
    result->types.push_back(input_val.type());
  }
  for (auto& entry : input.named_parameters) {
    if (entry.first == "all_flat") {
      if (entry.second.IsNull()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Cannot use NULL as argument for all_flat"));
      }
      result->all_flat = BooleanValue::Get(entry.second);
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unrecognized named parameter for test_vector_types"));
    }
  }
  return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> TestVectorTypesInit(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& bind_data = downCast<TestVectorBindData>(*input.bind_data);

  auto result = std::make_unique<TestVectorTypesData>();

  auto test_types = TestTypes();

  std::map<LogicalTypeId, TestType> test_type_map;
  for (auto& test_type : test_types) {
    auto type_id = test_type.type.id();
    test_type_map.insert(std::make_pair(type_id, std::move(test_type)));
  }

  TestVectorInfo info(bind_data.types, test_type_map, result->entries);
  TestVectorFlat::Generate(info);
  TestVectorConstant::Generate(info);
  TestVectorDictionary::Generate(info);
  TestVectorSequence::Generate(info);
  for (auto& entry : result->entries) {
    entry->Verify();
  }
  if (bind_data.all_flat) {
    for (auto& entry : result->entries) {
      entry->Flatten();
      entry->Verify();
    }
  }
  return std::move(result);
}

void TestVectorTypesFunction(ClientContext& context, TableFunctionInput& data_p,
                             DataChunk& output) {
  auto& data = downCast<TestVectorTypesData>(*data_p.global_state);
  if (data.offset >= data.entries.size()) {
    // finished returning values
    return;
  }
  output.Reference(*data.entries[data.offset]);
  data.offset.fetch_add(1, std::memory_order_relaxed);
}

static double TestVectorTypesProgress(
  ClientContext& context, const FunctionData* bind_data,
  const GlobalTableFunctionState* global_state) {
  auto& data = downCast<TestVectorTypesData>(*global_state);
  if (data.entries.empty()) {
    return 100.0;
  }
  return 100.0 * static_cast<double>(data.offset) /
         static_cast<double>(data.entries.size());
}

TableFunction TestVectorTypes() {
  TableFunction test_vector_types(
    "test_vector_types",
    FunctionSignature().AddPositionalOnly("column", LogicalType::ANY),
    TestVectorTypesFunction, TestVectorTypesBind, TestVectorTypesInit);
  test_vector_types.GetSignature()
    .AddArgs("args", LogicalType::ANY)
    .WithTypedKwargs("options", [](TypedKwargs& options) {
      options.Add("all_flat", LogicalType::BOOLEAN);
    });
  test_vector_types.table_scan_progress = TestVectorTypesProgress;
  return test_vector_types;
}

}  // namespace duckdb
