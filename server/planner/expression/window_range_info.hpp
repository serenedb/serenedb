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

#include <span>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/parser/expression/window.hpp"

namespace duckdb {

class Expression;

//! A coercion inserted while binding a RANGE boundary, without executable bind
//! data.
struct WindowRangeCast {
  LogicalType source_type;
  LogicalType target_type;
  bool try_cast;
  bool default_cast;

  void Serialize(Serializer& serializer) const;

  static bool Capture(const Expression& expression,
                      optional_ptr<const Expression> input,
                      std::vector<WindowRangeCast>& casts);
  static optional_ptr<const Expression> Match(
    const Expression& expression, std::span<const WindowRangeCast> casts);
};

//! Identifies the binder-produced call and its live operands; it owns no column
//! bindings or expressions.
struct WindowRangeBoundary {
  WindowBoundary boundary = WindowBoundary::INVALID;
  OrderType direction = OrderType::INVALID;
  Identifier function_name;
  std::vector<LogicalType> arguments;
  LogicalType return_type;
  LogicalType order_type;
  LogicalType offset_type;
  std::vector<WindowRangeCast> order_casts;
  std::vector<WindowRangeCast> result_casts;

  void Serialize(Serializer& serializer) const;

  static std::unique_ptr<WindowRangeBoundary> Capture(
    const Expression& expression, optional_ptr<const Expression> order,
    optional_ptr<const Expression> offset);
  optional_ptr<const Expression> Match(const Expression& expression,
                                       const Expression& order) const;
};

}  // namespace duckdb
