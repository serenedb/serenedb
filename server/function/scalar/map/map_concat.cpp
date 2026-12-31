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

#include <absl/algorithm/container.h>

#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/row_keys.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

struct MapConcatInput {
  explicit MapConcatInput(const Vector& map)
    : map(map), entries(map.Values<list_entry_t>()) {}

  const VectorIterator<string_t>& SortKeys() {
    if (!sort_keys) {
      auto& keys = MapVector::GetKeys(map);
      sort_key_data = std::make_unique<Vector>(LogicalType::BLOB, keys.size());
      CreateSortKeyHelpers::CreateSortKey(keys, OrderModifiers(),
                                          *sort_key_data);
      sort_keys = std::make_unique<VectorIterator<string_t>>(*sort_key_data);
    }
    return *sort_keys;
  }

  const Vector& map;
  VectorIterator<list_entry_t> entries;
  std::unique_ptr<Vector> sort_key_data;
  std::unique_ptr<VectorIterator<string_t>> sort_keys;
};

struct MapConcatSource {
  idx_t input;
  idx_t index;
};

struct MapConcatKey {
  string_t key;
  idx_t position;
};

template<typename GET_COMPONENT>
void GatherMapComponent(Vector& target, std::span<const MapConcatInput> inputs,
                        std::span<const MapConcatSource> sources,
                        GET_COMPONENT get_component) {
  const auto total = sources.size();
  std::vector<idx_t> starts(inputs.size() + 1, 0);
  for (auto& source : sources) {
    starts[source.input + 1]++;
  }
  idx_t used_inputs = 0;
  for (idx_t i = 0; i < inputs.size(); i++) {
    used_inputs += starts[i + 1] != 0;
    starts[i + 1] += starts[i];
  }
  SelectionVector sel(total);
  if (used_inputs == 1) {
    for (idx_t i = 0; i < total; i++) {
      sel.set_index(i, sources[i].index);
    }
    target.Slice(get_component(inputs[sources[0].input].map), sel, total);
    target.Flatten();
    return;
  }
  std::vector<idx_t> next(starts.begin(), starts.end() - 1);
  SelectionVector input_sel(total);
  for (idx_t i = 0; i < total; i++) {
    auto position = next[sources[i].input]++;
    input_sel.set_index(position, sources[i].index);
    sel.set_index(i, position);
  }
  Vector staged(target.GetType(), total);
  for (idx_t i = 0; i < inputs.size(); i++) {
    const auto length = starts[i + 1] - starts[i];
    if (length == 0) {
      continue;
    }
    SelectionVector segment(input_sel.data() + starts[i], length);
    staged.Append(get_component(inputs[i].map), segment, length,
                  VectorAppendMode::ALLOW_RESIZE);
  }
  target.Slice(staged, sel, total);
  target.Flatten();
}

idx_t KeysOfRow(std::span<const MapConcatInput> inputs, idx_t row) {
  return absl::c_accumulate(
    inputs, idx_t{0}, [&](idx_t keys, const MapConcatInput& input) {
      const auto list = input.entries[row];
      return keys + (list.IsValid() ? list.GetValue().length : 0);
    });
}

void MapConcatFunction(DataChunk& args, ExpressionState& state,
                       Vector& result) {
  if (result.GetType().id() == LogicalTypeId::SQLNULL) {
    // All inputs are NULL, just return NULL
    auto& validity = FlatVector::ValidityMutable(result);
    validity.SetInvalid(0);
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    return;
  }
  D_ASSERT(result.GetType().id() == LogicalTypeId::MAP);
  auto count = args.size();

  std::vector<MapConcatInput> inputs;
  inputs.reserve(args.ColumnCount());
  for (auto& map : args.data) {
    if (map.GetType().id() != LogicalTypeId::SQLNULL) {
      inputs.emplace_back(map);
    }
  }
  irs::TrackedVector<MapConcatSource> key_sources;
  irs::TrackedVector<MapConcatSource> value_sources;
  irs::containers::RowKeys<string_t> row_keys;
  irs::TrackedVector<MapConcatKey> known;
  const auto number_of = [&](const string_t& key) {
    return row_keys.NumberOf(
      key, known.size(),
      [&](size_t number) -> const string_t& { return known[number].key; });
  };
  auto result_data = FlatVector::Writer<list_entry_t>(result, count);
  for (idx_t row = 0; row < count; row++) {
    const auto row_start = key_sources.size();
    optional_idx first;
    bool all_null = true;
    bool indexed = false;
    for (idx_t i = 0; i < inputs.size(); i++) {
      auto entry = inputs[i].entries[row];
      if (!entry.IsValid()) {
        continue;
      }
      all_null = false;
      auto& list = entry.GetValue();
      if (list.length == 0) {
        continue;
      }
      if (!first.IsValid()) {
        first = i;
        for (idx_t k = 0; k < list.length; k++) {
          key_sources.push_back({i, list.offset + k});
          value_sources.push_back({i, list.offset + k});
        }
        continue;
      }
      if (!indexed) {
        indexed = true;
        row_keys.Start(KeysOfRow(inputs, row));
        known.clear();
        auto& first_keys = inputs[first.GetIndex()].SortKeys();
        for (idx_t position = row_start; position < key_sources.size();
             position++) {
          const auto& key = first_keys[key_sources[position].index].GetValue();
          if (number_of(key) == known.size()) {
            known.push_back({key, position});
          }
        }
      }
      auto& keys = inputs[i].SortKeys();
      for (idx_t k = 0; k < list.length; k++) {
        const auto index = list.offset + k;
        const auto& key = keys[index].GetValue();
        const auto number = number_of(key);
        if (number == known.size()) {
          known.push_back({key, key_sources.size()});
          key_sources.push_back({i, index});
          value_sources.push_back({i, index});
        } else {
          value_sources[known[number].position] = {i, index};
        }
      }
    }
    if (all_null) {
      result_data.WriteNull();
      continue;
    }
    result_data.WriteValue(
      list_entry_t(row_start, key_sources.size() - row_start));
  }
  const auto total = key_sources.size();
  if (total == 0) {
    return;
  }
  ListVector::SetListSize(result, total);
  GatherMapComponent(
    MapVector::GetKeys(result), inputs, key_sources,
    [](const Vector& map) -> const Vector& { return MapVector::GetKeys(map); });
  GatherMapComponent(MapVector::GetValues(result), inputs, value_sources,
                     [](const Vector& map) -> const Vector& {
                       return MapVector::GetValues(map);
                     });
  FlatVector::ValidityMutable(ListVector::GetChildMutable(result))
    .Resize(total);
}

bool IsEmptyMap(const LogicalType& map) {
  D_ASSERT(map.id() == LogicalTypeId::MAP);
  auto& key_type = MapType::KeyType(map);
  auto& value_type = MapType::ValueType(map);
  return key_type.id() == LogicalType::SQLNULL &&
         value_type.id() == LogicalType::SQLNULL;
}

std::unique_ptr<FunctionData> MapConcatBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto arg_count = arguments.size();
  if (arg_count < 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("The provided amount of arguments is incorrect, "
                            "please provide 2 or more maps"));
  }

  if (arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    // Prepared statement
    bound_function.GetArguments().emplace_back(LogicalTypeId::UNKNOWN);
    bound_function.SetReturnType(LogicalTypeId::SQLNULL);
    return nullptr;
  }

  LogicalType expected = LogicalType::SQLNULL;

  bool is_null = true;
  // Check and verify that all the maps are of the same type
  for (idx_t i = 0; i < arg_count; i++) {
    auto& arg = arguments[i];
    auto& map = arg->GetReturnType();
    if (map.id() == LogicalTypeId::UNKNOWN) {
      // Prepared statement
      bound_function.GetArguments().emplace_back(LogicalTypeId::UNKNOWN);
      bound_function.SetReturnType(LogicalTypeId::SQLNULL);
      return nullptr;
    }
    if (map.id() == LogicalTypeId::SQLNULL) {
      // The maps are allowed to be NULL
      continue;
    }
    if (map.id() != LogicalTypeId::MAP) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("MAP_CONCAT only takes map arguments"));
    }
    is_null = false;
    if (IsEmptyMap(map)) {
      // Map is allowed to be empty
      continue;
    }

    if (expected.id() == LogicalTypeId::SQLNULL) {
      expected = map;
    } else if (map != expected) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("'value' type of map differs between arguments, expected '",
                expected.ToString(), "', found '", map.ToString(),
                "' instead"));
    }
  }

  if (expected.id() == LogicalTypeId::SQLNULL && is_null == false) {
    expected = LogicalType::MAP(LogicalType::SQLNULL, LogicalType::SQLNULL);
  }
  bound_function.SetReturnType(expected);
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

}  // namespace

ScalarFunction MapConcatFun::GetFunction() {
  //! the arguments and return types are actually set in the binder function
  ScalarFunction fun("map_concat", {}, LogicalTypeId::LIST, MapConcatFunction,
                     MapConcatBind);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  return fun;
}

}  // namespace duckdb
