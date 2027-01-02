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
#include <cstdlib>
#include <limits>
#include <memory>
#include <string>

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/statement_of.hpp"

namespace duckdb {

enum class CursorOption : uint8_t {
  Binary,
  Insensitive,
  Asensitive,
  NoScroll,
  Scroll,
};

enum class CursorScroll : uint8_t {
  Default,
  Forward,
  Any,
};

class DeclareCursorStatement final
  : public StatementOf<DeclareCursorStatement,
                       StatementType::DECLARE_CURSOR_STATEMENT> {
 public:
  DeclareCursorStatement() = default;
  DeclareCursorStatement(const DeclareCursorStatement& other)
    : StatementOf{other},
      name{other.name},
      select{std::make_unique<SelectStatement>(*other.select)},
      scroll{other.scroll},
      binary{other.binary},
      hold{other.hold} {}

  std::string ToString() const final;

  Identifier name;
  std::unique_ptr<SelectStatement> select;
  CursorScroll scroll = CursorScroll::Default;
  bool binary = false;
  bool hold = false;
};

enum class FetchDirection : uint8_t {
  Forward,
  Backward,
  Absolute,
  Relative,
};

struct FetchTarget {
  static constexpr auto kAll = std::numeric_limits<int64_t>::max();

  FetchDirection direction = FetchDirection::Forward;
  int64_t count = 1;

  uint64_t MostRows() const noexcept {
    switch (direction) {
      case FetchDirection::Forward:
      case FetchDirection::Backward:
        return static_cast<uint64_t>(std::abs(count));
      case FetchDirection::Absolute:
      case FetchDirection::Relative:
        return 1;
    }
  }
};

struct FetchArguments {
  FetchTarget target;
  Identifier cursor;
};

class FetchStatement final
  : public StatementOf<FetchStatement, StatementType::FETCH_STATEMENT> {
 public:
  std::string ToString() const final;

  FetchTarget target;
  Identifier cursor;
  bool moves = false;
};

class CloseCursorStatement final
  : public StatementOf<CloseCursorStatement,
                       StatementType::CLOSE_CURSOR_STATEMENT> {
 public:
  std::string ToString() const final;

  Identifier cursor;
};

}  // namespace duckdb
