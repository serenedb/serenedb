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
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/parser/statement/cursor.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement_data.hpp"

namespace sdb::network::pg {

struct CursorDeclaration {
  std::string name;
  duckdb::CursorScroll scroll = duckdb::CursorScroll::Default;
  bool binary = false;
  bool hold = false;
};

struct CursorStep {
  uint64_t first = 0;
  uint64_t count = 0;
  uint64_t position = 0;
  bool backward = false;

  uint64_t Lowest() const noexcept {
    return backward ? first + 1 - count : first;
  }

  CursorStep Part(uint64_t skip, uint64_t rows) const noexcept {
    return {
      .first = backward ? first - skip : first + skip,
      .count = rows,
      .position = position,
      .backward = backward,
    };
  }
};

CursorStep StepOf(const duckdb::FetchTarget& target, uint64_t position,
                  uint64_t rows) noexcept;

class Cursor {
 public:
  Cursor(ConnectionContext& context, CursorDeclaration declared,
         std::string_view statement,
         const duckdb::PreparedStatementData& shape);
  ~Cursor();
  Cursor(const Cursor&) = delete;
  Cursor& operator=(const Cursor&) = delete;

  const CursorDeclaration& Declared() const noexcept { return _declared; }
  bool IsForgotten() const noexcept;

  uint64_t RowsAhead(const duckdb::FetchTarget& target) const noexcept;
  CursorStep Step(const duckdb::FetchTarget& target, bool moves, uint64_t begin,
                  uint64_t end);
  void Passed(uint64_t rows, bool ended) noexcept {
    position += rows + (ended ? 1 : 0);
  }

  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::Identifier> names;
  std::vector<sdb::pg::ColumnOrigin> origins;
  uint64_t position = 0;
  bool held = false;

 private:
  ConnectionContext& _context;
  CursorDeclaration _declared;
};

}  // namespace sdb::network::pg
