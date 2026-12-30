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

#include <optional>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/types/logical_type.hpp"

namespace duckdb {

struct TypeVisitor {
  template<typename F>
  static bool AnyChild(const LogicalType& type, F&& found) {
    if (!type.HasParameters()) {
      return false;
    }
    switch (type.id()) {
      using enum LogicalTypeId;
      case STRUCT:
      case TUPLE:
      case UNION: {
        const std::span fields{StructType::GetChildTypes(type)};
        for (const auto& [name, child] :
             fields.subspan(type.id() == UNION ? 1 : 0)) {
          if (found(std::string_view{name}, child)) {
            return true;
          }
        }
        return false;
      }
      case LIST:
        return found(std::string_view{}, ListType::GetChildType(type));
      case ARRAY:
        return found(std::string_view{}, ArrayType::GetChildType(type));
      case MAP:
        return found(std::string_view{}, MapType::KeyType(type)) ||
               found(std::string_view{}, MapType::ValueType(type));
      default:
        return false;
    }
  }

  template<typename F>
  static bool Contains(const LogicalType& type, F&& predicate) {
    return predicate(type) ||
           AnyChild(type, [&](std::string_view, const LogicalType& child) {
             return Contains(child, predicate);
           });
  }

  static bool Contains(const LogicalType& type, LogicalTypeId type_id) {
    return Contains(
      type, [&](const LogicalType& child) { return child.id() == type_id; });
  }

  //! Values with a list of any length, or of one of the other types
  template<LogicalTypeId... OTHERS>
  static bool HoldsLists(const LogicalType& type) {
    return Contains(type, [](const LogicalType& part) {
      return part.InternalType() == PhysicalType::LIST ||
             part.id() == LogicalTypeId::VARIANT ||
             (... || (part.id() == OTHERS));
    });
  }

  static bool EqualValuesCanDiffer(const LogicalType& type) {
    return Contains(type, [](const LogicalType& part) {
      switch (part.id()) {
        case LogicalTypeId::FLOAT:
        case LogicalTypeId::DOUBLE:
        case LogicalTypeId::INTERVAL:
        case LogicalTypeId::VARIANT:
          return true;
        case LogicalTypeId::VARCHAR:
          return !StringType::GetCollation(part).empty();
        default:
          return false;
      }
    });
  }

  template<typename F>
  static LogicalType ReplaceChildren(const LogicalType& type, F&& replace) {
    if (!type.HasParameters()) {
      return type;
    }
    const auto replaced = [&](child_list_t<LogicalType> children) {
      for (auto& child : children) {
        child.second = replace(child.second);
      }
      return children;
    };
    switch (type.id()) {
      using enum LogicalTypeId;
      case STRUCT:
        return LogicalType::STRUCT(replaced(StructType::GetChildTypes(type)));
      case TUPLE:
        return LogicalType::TUPLE(replaced(StructType::GetChildTypes(type)));
      case UNION:
        return LogicalType::UNION(replaced(UnionType::CopyMemberTypes(type)));
      case LIST:
        return LogicalType::LIST(replace(ListType::GetChildType(type)));
      case ARRAY:
        return LogicalType::ARRAY(replace(ArrayType::GetChildType(type)),
                                  ArrayType::GetSize(type));
      case MAP:
        return LogicalType::MAP(replace(MapType::KeyType(type)),
                                replace(MapType::ValueType(type)));
      default:
        return type;
    }
  }

  template<typename F>
  static LogicalType VisitReplace(const LogicalType& type, F&& func) {
    bool changed = false;
    const auto replaced = ReplaceChildren(type, [&](const LogicalType& child) {
      auto result = VisitReplace(child, func);
      changed = changed || &result.GetTypeInfo() != &child.GetTypeInfo();
      return result;
    });
    return func(changed ? replaced : type);
  }

  static LogicalType ChildrenAsText(const LogicalType& type) {
    return ReplaceChildren(type, [](const LogicalType&) -> LogicalType {
      return LogicalType::VARCHAR;
    });
  }

  static LogicalType NullsAsText(const LogicalType& type) {
    return VisitReplace(type, [](const LogicalType& part) {
      return part.id() == LogicalTypeId::SQLNULL ? LogicalType::VARCHAR : part;
    });
  }

  template<typename F>
  static LogicalType Replace(const LogicalType& type, F&& replacement) {
    if (std::optional<LogicalType> replaced = replacement(type)) {
      return *std::move(replaced);
    }
    bool changed = false;
    auto result = ReplaceChildren(type, [&](const LogicalType& child) {
      auto replaced = Replace(child, replacement);
      changed = changed || replaced != child;
      return replaced;
    });
    return changed ? result : type;
  }
};

}  // namespace duckdb
