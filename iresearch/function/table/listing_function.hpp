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

#include <array>
#include <atomic>
#include <concepts>
#include <functional>
#include <iterator>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/error_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

template<typename Get, typename Type = std::nullptr_t>
struct Col {
  std::string_view name;
  Get get;
  Type type = nullptr;
};

template<typename T>
struct ListedCell {
  static_assert(std::is_convertible_v<const T&, std::string_view>,
                "a listing has no column type for this value");

  static LogicalType Type() { return LogicalType::VARCHAR; }
  static void Write(Vector& vector, idx_t row, std::string_view value) {
    if (!Value::StringIsValid(value)) {
      throw ErrorManager::InvalidUnicodeError(value, "value construction");
    }
    FlatVector::GetDataMutable<string_t>(vector)[row] =
      StringVector::AddStringOrBlob(vector, value);
  }
};

template<>
struct ListedCell<Identifier> {
  static LogicalType Type() { return LogicalType::VARCHAR; }
  static void Write(Vector& vector, idx_t row, const Identifier& value) {
    ListedCell<std::string_view>::Write(vector, row, value.GetIdentifierName());
  }
};

template<>
struct ListedCell<string_t> {
  static LogicalType Type() { return LogicalType::VARCHAR; }
  static void Write(Vector& vector, idx_t row, const string_t& value) {
    ListedCell<std::string_view>::Write(vector, row, value.AsView());
  }
};

template<>
struct ListedCell<const std::string*> {
  static LogicalType Type() { return LogicalType::VARCHAR; }
  static void Write(Vector& vector, idx_t row, const std::string* value) {
    if (value) {
      ListedCell<std::string_view>::Write(vector, row, *value);
    } else {
      FlatVector::SetNull(vector, row, true);
    }
  }
};

template<>
struct ListedCell<bool> {
  static LogicalType Type() { return LogicalType::BOOLEAN; }
  static void Write(Vector& vector, idx_t row, bool value) {
    FlatVector::GetDataMutable<bool>(vector)[row] = value;
  }
};

template<>
struct ListedCell<int32_t> {
  static LogicalType Type() { return LogicalType::INTEGER; }
  static void Write(Vector& vector, idx_t row, int32_t value) {
    FlatVector::GetDataMutable<int32_t>(vector)[row] = value;
  }
};

template<std::integral T>
struct ListedCell<T> {
  static LogicalType Type() { return LogicalType::BIGINT; }
  static void Write(Vector& vector, idx_t row, T value) {
    FlatVector::GetDataMutable<int64_t>(vector)[row] =
      NumericCast<int64_t>(value);
  }
};

template<>
struct ListedCell<double> {
  static LogicalType Type() { return LogicalType::DOUBLE; }
  static void Write(Vector& vector, idx_t row, double value) {
    FlatVector::GetDataMutable<double>(vector)[row] = value;
  }
};

template<>
struct ListedCell<Value> {
  static void Write(Vector& vector, idx_t row, const Value& value) {
    vector.SetValue(row, value);
  }
};

template<typename T>
struct ListedCell<std::optional<T>> {
  static LogicalType Type() { return ListedCell<T>::Type(); }
  static void Write(Vector& vector, idx_t row, const std::optional<T>& value) {
    if (value) {
      ListedCell<T>::Write(vector, row, *value);
    } else {
      FlatVector::SetNull(vector, row, true);
    }
  }
};

template<>
struct ListedCell<optional_idx> {
  static LogicalType Type() { return LogicalType::BIGINT; }
  static void Write(Vector& vector, idx_t row, optional_idx value) {
    if (value.IsValid()) {
      ListedCell<idx_t>::Write(vector, row, value.GetIndex());
    } else {
      FlatVector::SetNull(vector, row, true);
    }
  }
};

inline idx_t AppendListedElements(Vector& vector, idx_t row, idx_t count) {
  const auto offset = ListVector::GetListSize(vector);
  ListVector::Reserve(vector, offset + count);
  ListVector::SetListSize(vector, offset + count);
  FlatVector::GetDataMutable<list_entry_t>(vector)[row] = {offset, count};
  return offset;
}

template<std::ranges::forward_range T>
  requires(!std::is_convertible_v<const T&, std::string_view>)
struct ListedCell<T> {
  using Element = ListedCell<std::ranges::range_value_t<T>>;

  static LogicalType Type() { return LogicalType::LIST(Element::Type()); }
  static void Write(Vector& vector, idx_t row, auto&& values) {
    auto offset = AppendListedElements(
      vector, row, std::distance(values.begin(), values.end()));
    auto& elements = ListVector::GetChildMutable(vector);
    for (auto&& value : values) {
      Element::Write(elements, offset++, value);
    }
  }
};

template<>
struct ListedCell<InsertionOrderPreservingMap<std::string>> {
  static LogicalType Type() {
    return LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
  }
  static void Write(Vector& vector, idx_t row,
                    const InsertionOrderPreservingMap<std::string>& entries) {
    auto offset = AppendListedElements(vector, row, entries.size());
    auto& fields =
      StructVector::GetEntries(ListVector::GetChildMutable(vector));
    for (const auto& [key, value] : entries) {
      ListedCell<std::string_view>::Write(fields[0], offset, key);
      ListedCell<std::string_view>::Write(fields[1], offset, value);
      offset++;
    }
  }
};

inline const std::string* NonEmptyText(const std::string& text) {
  return text.empty() ? nullptr : &text;
}
const std::string* NonEmptyText(std::string&& text) = delete;

inline const std::string* TextOf(const Value& value) {
  return value.IsNull() ? nullptr : &StringValue::Get(value);
}
const std::string* TextOf(Value&& value) = delete;

template<typename Row, typename Rows = std::vector<Row>>
class ListedRows {
 public:
  ListedRows(Rows rows) : rows(std::move(rows)) {}

  Row* Next(ClientContext&) {
    return next < rows.size() ? &rows[next++] : nullptr;
  }
  double Progress() const {
    return rows.empty() ? 100.0
                        : 100.0 * static_cast<double>(next) /
                            static_cast<double>(rows.size());
  }

 private:
  Rows rows;
  idx_t next = 0;
};

inline ListedRows<std::monostate> ListOneRow(ClientContext&,
                                             TableFunctionInitInput&) {
  return std::vector<std::monostate>(1);
}

template<const auto& COLUMNS, auto List, auto BindInput>
struct Listing {
  using Rows = std::invoke_result_t<decltype(List), ClientContext&,
                                    TableFunctionInitInput&>;
  using Row = std::remove_pointer_t<decltype(std::declval<Rows&>().Next(
    std::declval<ClientContext&>()))>;
  using Writer = void (*)(ClientContext& context, Row& row, Vector& vector,
                          idx_t index);

  struct State final : public GlobalTableFunctionState {
    State(ClientContext& context, TableFunctionInitInput& input)
      : rows(List(context, input)), column_ids(input.column_ids) {}

    Rows rows;
    std::vector<column_t> column_ids;
    std::atomic<double> progress{0};
  };

  template<size_t I>
  static decltype(auto) Get(ClientContext& context, Row& row) {
    const auto& get = std::get<I>(COLUMNS).get;
    if constexpr (std::is_invocable_v<decltype(get), ClientContext&, Row&>) {
      return std::invoke(get, context, row);
    } else {
      return std::invoke(get, row);
    }
  }

  template<size_t I>
  using Cell = ListedCell<std::remove_cvref_t<decltype(Get<I>(
    std::declval<ClientContext&>(), std::declval<Row&>()))>>;

  template<size_t I>
  static LogicalType ColumnType() {
    const auto& type = std::get<I>(COLUMNS).type;
    if constexpr (std::is_same_v<decltype(type), const std::nullptr_t&>) {
      return Cell<I>::Type();
    } else {
      return type();
    }
  }

  template<size_t I>
  static void Write(ClientContext& context, Row& row, Vector& vector,
                    idx_t index) {
    Cell<I>::Write(vector, index, Get<I>(context, row));
  }

  template<size_t... I>
  static constexpr std::array<Writer, sizeof...(I)> MakeWriters(
    std::index_sequence<I...>) {
    return {&Write<I>...};
  }

  template<size_t... I>
  static void Describe(std::vector<LogicalType>& return_types,
                       std::vector<Identifier>& names,
                       std::index_sequence<I...>) {
    (names.emplace_back(std::get<I>(COLUMNS).name), ...);
    (return_types.push_back(ColumnType<I>()), ...);
  }

  using Indexes = std::make_index_sequence<
    std::tuple_size_v<std::remove_cvref_t<decltype(COLUMNS)>>>;

  static std::unique_ptr<FunctionData> Bind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
    Describe(return_types, names, Indexes{});
    if constexpr (std::is_null_pointer_v<decltype(BindInput)>) {
      return nullptr;
    } else {
      return BindInput(context, input);
    }
  }

  static std::unique_ptr<GlobalTableFunctionState> Init(
    ClientContext& context, TableFunctionInitInput& input) {
    return std::make_unique<State>(context, input);
  }

  static void Scan(ClientContext& context, TableFunctionInput& input,
                   DataChunk& output) {
    static constexpr auto WRITERS = MakeWriters(Indexes{});
    auto& state = downCast<State>(*input.global_state);
    idx_t count = 0;
    while (count < STANDARD_VECTOR_SIZE) {
      auto* row = state.rows.Next(context);
      if (!row) {
        break;
      }
      for (idx_t i = 0; i < state.column_ids.size(); i++) {
        WRITERS[state.column_ids[i]](context, *row, output.data[i], count);
      }
      count++;
    }
    output.SetChildCardinality(count);
    state.progress.store(state.rows.Progress(), std::memory_order_relaxed);
  }

  static double Progress(ClientContext&, const FunctionData*,
                         const GlobalTableFunctionState* global_state) {
    return downCast<State>(*global_state)
      .progress.load(std::memory_order_relaxed);
  }
};

template<const auto& COLUMNS, auto List, auto BindInput = nullptr>
TableFunction ListingFunction(
  Identifier name, FunctionSignature signature = FunctionSignature()) {
  using Functions = Listing<COLUMNS, List, BindInput>;
  TableFunction function(std::move(name), std::move(signature), Functions::Scan,
                         Functions::Bind, Functions::Init);
  function.projection_pushdown = true;
  function.table_scan_progress = Functions::Progress;
  return function;
}

}  // namespace duckdb
