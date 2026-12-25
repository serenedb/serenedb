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

#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <string>

namespace duckdb {

enum class TransactionType : uint8_t {
  INVALID,
  BEGIN_TRANSACTION,
  COMMIT,
  ROLLBACK,
};

enum class TransactionModifierType : uint8_t {
  TRANSACTION_DEFAULT_MODIFIER,
  TRANSACTION_READ_ONLY,
  TRANSACTION_READ_WRITE,
};

enum class TransactionIsolationLevel : uint8_t {
  TRANSACTION_DEFAULT_ISOLATION,
  READ_UNCOMMITTED,
  READ_COMMITTED,
  REPEATABLE_READ,
  SERIALIZABLE,
};

struct TransactionInfo {
  std::string ToString() const;
  std::string ModesToString() const;

  TransactionType type = TransactionType::INVALID;
  TransactionModifierType modifier =
    TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER;
  TransactionIsolationLevel isolation_level =
    TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION;
  std::optional<bool> deferrable;
  bool start = false;
  bool chain = false;
};

}  // namespace duckdb

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<duckdb::TransactionIsolationLevel>(
  duckdb::TransactionIsolationLevel value) noexcept {
  switch (value) {
    case duckdb::TransactionIsolationLevel::READ_UNCOMMITTED:
      return "read uncommitted";
    case duckdb::TransactionIsolationLevel::READ_COMMITTED:
      return "read committed";
    case duckdb::TransactionIsolationLevel::REPEATABLE_READ:
      return "repeatable read";
    case duckdb::TransactionIsolationLevel::SERIALIZABLE:
      return "serializable";
    default:
      return default_tag;
  }
}
