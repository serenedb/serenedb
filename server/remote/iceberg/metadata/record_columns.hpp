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

#include <absl/algorithm/container.h>

#include <array>
#include <cstdint>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/vector.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/remote/iceberg/metadata/column_definition.hpp"

namespace sdb::remote {

struct ColumnRules {
  std::array<int32_t, 2> nested_ids{};
  int32_t since = 1;
  bool required = false;
  bool written_non_null = required;
  bool zero_if_missing = false;
};

template<typename Member>
struct RecordColumn {
  const char* name;
  int32_t id;
  Member member;
  ColumnRules rules = {};
};

std::unique_ptr<duckdb::IcebergColumnDefinition> NewColumn(std::string name,
                                                           int32_t id,
                                                           bool required);
void SetStruct(
  duckdb::IcebergColumnDefinition& column,
  std::vector<std::unique_ptr<duckdb::IcebergColumnDefinition>> fields);

[[noreturn]] void ThrowNull(const char* column);
[[noreturn]] void ThrowNegative(const char* column);
[[noreturn]] void ThrowNullElement(const char* column);
[[noreturn]] void ThrowNullOfKey(const char* column, int32_t key);

template<typename T>
concept HasColumns = requires { T::Columns(); };

template<typename Record>
void ForEachColumn(int32_t version, auto&& visit) {
  std::apply(
    [&](const auto&... column) {
      size_t index = 0;
      ((column.rules.since <= version ? visit(column, index++) : void()), ...);
    },
    Record::Columns());
}

template<typename T>
struct ColumnType;

template<typename T>
std::unique_ptr<duckdb::IcebergColumnDefinition> DescribeAs(
  std::string name, int32_t id, const ColumnRules& rules, int32_t version) {
  auto column = NewColumn(std::move(name), id, rules.written_non_null);
  ColumnType<T>::Describe(*column, version, rules.nested_ids);
  if (rules.zero_if_missing) {
    column->initial_default = std::make_unique<duckdb::Value>(
      duckdb::Value::Numeric(column->type, int64_t{0}));
  }
  return column;
}

template<typename T>
struct ColumnType {
  static constexpr bool kUnsigned =
    std::is_unsigned_v<T> && !std::is_same_v<T, bool>;
  using Stored = decltype([] {
    if constexpr (std::is_enum_v<T>) {
      return int32_t{};
    } else if constexpr (kUnsigned) {
      return std::make_signed_t<T>{};
    } else {
      return T{};
    }
  }());

  static void Describe(duckdb::IcebergColumnDefinition& column, int32_t,
                       std::array<int32_t, 2>) {
    column.type = duckdb::PrimitiveToLogicalType<Stored>();
  }
  static void Read(const char* name, const auto& entry, T& member) {
    const Stored value = entry.GetValueUnsafe();
    if constexpr (kUnsigned) {
      if (value < 0) {
        ThrowNegative(name);
      }
    }
    member = static_cast<T>(value);
  }
  static void Write(auto& writer, const T& member) {
    writer.WriteValue(static_cast<Stored>(member));
  }
};

template<>
struct ColumnType<std::string> {
  using Stored = duckdb::string_t;

  static void Describe(duckdb::IcebergColumnDefinition& column, int32_t,
                       std::array<int32_t, 2>) {
    column.type = duckdb::LogicalType::VARCHAR;
  }
  static void Read(const char*, const auto& entry, std::string& member) {
    member = entry.GetValueUnsafe().AsView();
  }
  static void Write(auto& writer, const std::string& member) {
    writer.WriteStringRef(duckdb::string_t{member});
  }
};

template<>
struct ColumnType<duckdb::Value> {
  using Stored = duckdb::string_t;

  static void Describe(duckdb::IcebergColumnDefinition& column, int32_t,
                       std::array<int32_t, 2>) {
    column.type = duckdb::LogicalType::BLOB;
  }
  static void Read(const char*, const auto& entry, duckdb::Value& member) {
    member = duckdb::Value::BLOB_RAW(entry.GetValueUnsafe().AsView());
  }
  static void Write(auto& writer, const duckdb::Value& member) {
    if (member.IsNull()) {
      writer.WriteNull();
    } else {
      writer.WriteStringRef(member.GetValueUnsafe<duckdb::string_t>());
    }
  }
};

template<typename T>
struct ColumnType<std::optional<T>> : ColumnType<T> {
  static void Read(const char* name, const auto& entry,
                   std::optional<T>& member) {
    ColumnType<T>::Read(name, entry, member.emplace());
  }
  static void Write(auto& writer, const std::optional<T>& member) {
    if (member) {
      ColumnType<T>::Write(writer, *member);
    } else {
      writer.WriteNull();
    }
  }
};

template<typename T, typename Allocator>
struct ColumnType<std::vector<T, Allocator>> {
  using List = std::vector<T, Allocator>;
  using Stored = duckdb::VectorListType<typename ColumnType<T>::Stored>;

  static void Describe(duckdb::IcebergColumnDefinition& column, int32_t version,
                       std::array<int32_t, 2> ids) {
    column.type = duckdb::LogicalTypeId::LIST;
    column.AddChild(DescribeAs<T>("list", ids[0], {.required = true}, version));
  }
  static void Read(const char* name, const auto& entry, List& member) {
    member.reserve(entry.GetListLength());
    for (const auto element : entry.GetChildValues()) {
      if (!element.IsValid()) {
        ThrowNullElement(name);
      }
      ColumnType<T>::Read(name, element, member.emplace_back());
    }
  }
  static void Write(auto& writer, const List& member) {
    if (member.empty()) {
      writer.WriteNull();
      return;
    }
    auto element = member.begin();
    for (auto& element_writer : writer.WriteList(member.size())) {
      ColumnType<T>::Write(element_writer, *element++);
    }
  }
};

template<typename T, typename Hash, typename Eq, typename Allocator>
struct ColumnType<
  irs::containers::FlatHashMap<int32_t, T, Hash, Eq, Allocator>> {
  using Map = irs::containers::FlatHashMap<int32_t, T, Hash, Eq, Allocator>;
  using Stored = duckdb::VectorListType<
    duckdb::VectorStructType<int32_t, typename ColumnType<T>::Stored>>;

  static void Describe(duckdb::IcebergColumnDefinition& column, int32_t version,
                       std::array<int32_t, 2> ids) {
    column.type = duckdb::LogicalTypeId::MAP;
    column.AddChild(
      DescribeAs<int32_t>("key", ids[0], {.required = true}, version));
    column.AddChild(
      DescribeAs<T>("value", ids[1], {.required = true}, version));
  }
  static void Read(const char* name, const auto& entry, Map& member) {
    member.reserve(entry.GetListLength());
    for (const auto item : entry.GetChildValues()) {
      const int32_t key = item.template GetChildValue<0>().GetValueUnsafe();
      const auto value = item.template GetChildValue<1>();
      auto& mapped = member[key];
      if (value.IsValid()) {
        ColumnType<T>::Read(name, value, mapped);
      } else if constexpr (std::is_same_v<T, duckdb::Value>) {
        mapped = duckdb::Value{duckdb::LogicalType::BLOB};
      } else {
        ThrowNullOfKey(name, key);
      }
    }
  }
  static void Write(auto& writer, const Map& member) {
    irs::TrackedVector<const typename Map::value_type*> items;
    items.reserve(member.size());
    for (const auto& item : member) {
      items.push_back(&item);
    }
    absl::c_sort(items, [](const auto* left, const auto* right) {
      return left->first < right->first;
    });
    auto item = items.begin();
    for (auto& item_writer : writer.WriteList(items.size())) {
      item_writer.WriteValue([&](auto& key, auto& value) {
        key.WriteValue((*item)->first);
        ColumnType<T>::Write(value, (*item)->second);
      });
      ++item;
    }
  }
};

template<typename Record, typename Member>
using MemberOf =
  std::remove_cvref_t<std::invoke_result_t<const Member&, const Record&>>;

template<typename Record, typename Member>
std::unique_ptr<duckdb::IcebergColumnDefinition> Describe(
  const RecordColumn<Member>& column, int32_t version) {
  return DescribeAs<MemberOf<Record, Member>>(column.name, column.id,
                                              column.rules, version);
}

template<typename Record>
std::vector<std::unique_ptr<duckdb::IcebergColumnDefinition>> SchemaOf(
  int32_t version) {
  std::vector<std::unique_ptr<duckdb::IcebergColumnDefinition>> schema;
  ForEachColumn<Record>(version, [&](const auto& column, size_t) {
    schema.push_back(Describe<Record>(column, version));
  });
  return schema;
}

template<typename Record, typename Member>
void ReadEntry(const RecordColumn<Member>& column, const auto& entry,
               Record& record) {
  if (entry.IsValid()) {
    ColumnType<MemberOf<Record, Member>>::Read(
      column.name, entry, std::invoke(column.member, record));
  } else if (column.rules.required) {
    ThrowNull(column.name);
  }
}

template<HasColumns Record>
struct ColumnType<Record> {
  static constexpr auto kColumns = Record::Columns();
  using Indexes =
    std::make_index_sequence<std::tuple_size_v<decltype(kColumns)>>;
  using Stored = decltype([]<typename... Members>(
                            const std::tuple<RecordColumn<Members>...>&) {
    return std::type_identity<duckdb::VectorStructType<
      typename ColumnType<MemberOf<Record, Members>>::Stored...>>{};
  }(kColumns))::type;

  static void Describe(duckdb::IcebergColumnDefinition& column, int32_t version,
                       std::array<int32_t, 2>) {
    SetStruct(column, SchemaOf<Record>(version));
  }
  static void Read(const char*, const auto& entry, Record& member) {
    [&]<size_t... I>(std::index_sequence<I...>) {
      (ReadEntry(std::get<I>(kColumns), entry.template GetChildValue<I>(),
                 member),
       ...);
    }(Indexes{});
  }
  static void Write(auto& writer, const Record& member) {
    writer.WriteValue([&](auto&... child) {
      std::apply(
        [&]<typename... Members>(const RecordColumn<Members>&... column) {
          (ColumnType<MemberOf<Record, Members>>::Write(
             child, std::invoke(column.member, member)),
           ...);
        },
        kColumns);
    });
  }
};

template<typename Member>
void ReadColumn(const RecordColumn<Member>& column,
                const duckdb::Vector& vector, auto&& rows, auto record_of) {
  using Record =
    std::remove_cvref_t<decltype(std::invoke(record_of, *std::begin(rows)))>;
  const auto entries =
    vector.Values<typename ColumnType<MemberOf<Record, Member>>::Stored>();
  for (size_t i = 0; auto& row : rows) {
    ReadEntry(column, entries[i++], std::invoke(record_of, row));
  }
}

template<typename Member>
void WriteColumn(const RecordColumn<Member>& column, duckdb::Vector& vector,
                 auto&& rows, auto record_of) {
  using Record =
    std::remove_cvref_t<decltype(std::invoke(record_of, *std::begin(rows)))>;
  using Type = ColumnType<MemberOf<Record, Member>>;
  duckdb::VectorWriter<typename Type::Stored> writer{vector, std::size(rows),
                                                     0};
  for (const auto& row : rows) {
    Type::Write(writer,
                std::invoke(column.member, std::invoke(record_of, row)));
  }
}

}  // namespace sdb::remote
