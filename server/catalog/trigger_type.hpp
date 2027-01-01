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

#pragma once

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class TriggerTiming : uint8_t {
  BEFORE = 0,
  AFTER = 1,
  INSTEAD_OF = 2,
};

enum class TriggerEventType : uint8_t {
  INSERT_EVENT = 0,
  DELETE_EVENT = 1,
  UPDATE_EVENT = 2,
};

enum class TriggerForEach : uint8_t {
  STATEMENT = 0,
  ROW = 1,
};

//! When a trigger fires, relative to the session's replication role
enum class TriggerFiring : uint8_t {
  ORIGIN = 0,
  DISABLED = 1,
  REPLICA = 2,
  ALWAYS = 3,
};

//! The session_replication_role setting: replica sessions apply replicated
//! changes
enum class ReplicationRole : uint8_t {
  ORIGIN = 0,
  REPLICA = 1,
  LOCAL = 2,
};

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t customize::enum_name<duckdb::TriggerTiming>(
  duckdb::TriggerTiming value) noexcept {
  if (value == duckdb::TriggerTiming::INSTEAD_OF) {
    return "INSTEAD OF";
  }
  return default_tag;
}

template<>
constexpr customize::customize_t customize::enum_name<duckdb::TriggerEventType>(
  duckdb::TriggerEventType value) noexcept {
  switch (value) {
    case duckdb::TriggerEventType::INSERT_EVENT:
      return "INSERT";
    case duckdb::TriggerEventType::DELETE_EVENT:
      return "DELETE";
    case duckdb::TriggerEventType::UPDATE_EVENT:
      return "UPDATE";
  }
  return default_tag;
}

}  // namespace magic_enum
