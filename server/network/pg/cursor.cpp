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
#include "server/network/pg/cursor.hpp"

#include <algorithm>
#include <string>
#include <utility>

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace sdb::network::pg {

using duckdb::CursorScroll;
using duckdb::FetchDirection;
using duckdb::FetchTarget;

CursorStep StepOf(const FetchTarget& target, uint64_t position,
                  uint64_t rows) noexcept {
  const auto end = rows + 1;
  const bool negative = target.count < 0;
  const auto count =
    static_cast<uint64_t>(negative ? -target.count : target.count);
  const auto onto = [&](uint64_t row) -> CursorStep {
    return {
      .first = row,
      .count = row != 0 && row != end ? uint64_t{1} : uint64_t{0},
      .position = row,
    };
  };
  const auto ahead = count < end - position ? position + count : end;
  const auto behind = count < position ? position - count : 0;
  switch (target.direction) {
    case FetchDirection::Absolute:
      if (negative) {
        return onto(count < end ? end - count : 0);
      }
      return onto(std::min(count, end));
    case FetchDirection::Relative:
      return onto(negative ? behind : ahead);
    case FetchDirection::Forward:
    case FetchDirection::Backward:
      break;
  }
  if (count == 0) {
    return onto(position);
  }
  if ((target.direction == FetchDirection::Backward) != negative) {
    const auto last = std::max<uint64_t>(behind, 1);
    return {
      .first = position - 1,
      .count = position > last ? position - last : 0,
      .position = behind,
      .backward = true,
    };
  }
  const auto last = std::min(ahead, rows);
  return {
    .first = position + 1,
    .count = last > position ? last - position : 0,
    .position = ahead,
  };
}

Cursor::Cursor(ConnectionContext& context, CursorDeclaration declared,
               std::string_view statement,
               const duckdb::PreparedStatementData& shape)
  : types{shape.types},
    names{shape.names},
    origins{shape.origins},
    _context{context},
    _declared{std::move(declared)} {
  _context.cursors.try_emplace(
    _declared.name,
    OpenCursor{
      .statement = std::string{statement},
      .created =
        duckdb::timestamp_tz_t{duckdb::Timestamp::GetCurrentTimestamp()},
      .holdable = _declared.hold,
      .binary = _declared.binary,
      .scrollable = _declared.scroll == CursorScroll::Any,
    });
}

Cursor::~Cursor() { _context.cursors.erase(_declared.name); }

bool Cursor::IsForgotten() const noexcept {
  return !_context.cursors.contains(_declared.name);
}

uint64_t Cursor::RowsAhead(const FetchTarget& target) const noexcept {
  if (target.count <= 0 || _declared.scroll == CursorScroll::Any) {
    return 0;
  }
  const auto count = static_cast<uint64_t>(target.count);
  switch (target.direction) {
    case FetchDirection::Forward:
      return count;
    case FetchDirection::Backward:
      return 0;
    case FetchDirection::Absolute:
      return count == position + 1 ? 1 : 0;
    case FetchDirection::Relative:
      return count == 1 ? 1 : 0;
  }
}

CursorStep Cursor::Step(const FetchTarget& target, bool moves, uint64_t begin,
                        uint64_t end) {
  const auto step = StepOf(target, position, end);
  const auto passed =
    _declared.scroll == CursorScroll::Forward ? position : begin;
  const bool stays = moves && target.count == 0 &&
                     target.direction != FetchDirection::Absolute;
  if (!stays && (step.position < passed ||
                 (step.count != 0 && step.Lowest() <= passed))) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("cursor can only scan forward"),
      ERR_HINT("Declare it with SCROLL option to enable backward scan."));
  }
  position = step.position;
  return step;
}

}  // namespace sdb::network::pg
