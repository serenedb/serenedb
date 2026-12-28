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

#include <concepts>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "server/parser/keyword_helper.hpp"

namespace duckdb {

class Deserializer;
class Serializer;
struct QualifiedName;

struct QualifiedNameView {
  QualifiedNameView(const QualifiedName& name) noexcept;
  explicit QualifiedNameView(std::span<const Identifier> parts);

  bool IsQualified() const noexcept {
    return temporary || !schema.empty() || !place.empty();
  }
  std::string ToString() const;

  bool temporary = false;
  std::string_view place;
  std::string_view schema;
  std::string_view name;
};

struct QualifiedName {
  QualifiedName() = default;
  QualifiedName(std::convertible_to<Identifier> auto&& name)
    : name{std::forward<decltype(name)>(name)} {}
  QualifiedName(Identifier schema, Identifier name)
    : schema{std::move(schema)}, name{std::move(name)} {}
  QualifiedName(Identifier place, Identifier schema, Identifier name)
    : place{std::move(place)},
      schema{std::move(schema)},
      name{std::move(name)} {}

  static QualifiedName FromParts(std::vector<Identifier> parts);
  static QualifiedName SchemaFromParts(std::vector<Identifier> parts);
  static QualifiedName Parse(std::string_view text);
  static std::optional<QualifiedName> TryParse(std::string_view text);
  static std::optional<std::vector<Identifier>> SplitParts(
    std::string_view text);
  static std::optional<std::vector<Identifier>> SplitParts(
    std::string_view text, idx_t& pos, char end);

  bool empty() const noexcept { return name.empty(); }
  bool IsQualified() const noexcept {
    return temporary || !schema.empty() || !place.empty();
  }
  bool EndsWith(const QualifiedNameView& written) const noexcept;
  std::vector<Identifier> Parts() const;
  std::string ToString() const { return QualifiedNameView{*this}.ToString(); }
  std::string ToBuiltinString() const;

  bool operator==(const QualifiedName&) const = default;

  template<typename H>
  friend H AbslHashValue(H state, const QualifiedName& name) {
    return H::combine(std::move(state), name.temporary, name.place, name.schema,
                      name.name);
  }

  void Serialize(Serializer& serializer) const;
  static QualifiedName Deserialize(Deserializer& deserializer);

  bool temporary = false;
  Identifier place;
  Identifier schema;
  Identifier name;
};

inline QualifiedNameView::QualifiedNameView(const QualifiedName& name) noexcept
  : temporary{name.temporary},
    place{name.place},
    schema{name.schema},
    name{name.name} {}

size_t EndOfName(std::string_view text) noexcept;

struct QualifiedColumnName {
  QualifiedColumnName() = default;
  QualifiedColumnName(Identifier column) : column{std::move(column)} {}
  QualifiedColumnName(QualifiedName table, Identifier column)
    : table{std::move(table)}, column{std::move(column)} {}

  static QualifiedColumnName FromParts(std::vector<Identifier> parts);

  bool operator==(const QualifiedColumnName&) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const QualifiedColumnName& name) {
    return H::combine(std::move(state), name.column);
  }

  std::string ToString() const;

  void Serialize(Serializer& serializer) const;
  static QualifiedColumnName Deserialize(Deserializer& deserializer);

  QualifiedName table;
  Identifier column;
};

bool EndsWithIgnoringCase(const QualifiedName& name,
                          const QualifiedNameView& written);

}  // namespace duckdb
