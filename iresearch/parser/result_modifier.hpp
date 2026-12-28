////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <vector>

#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

class Deserializer;
class Serializer;

enum class ResultModifierType : uint8_t {
  LIMIT_MODIFIER = 1,
  ORDER_MODIFIER = 2,
  DISTINCT_MODIFIER = 3,
};

enum class LimitValueType : uint8_t {
  ROW_COUNT = 0,
  PERCENTAGE = 1,
};

const char* ToString(ResultModifierType value);

//! A ResultModifier
class ResultModifier {
 public:
  explicit ResultModifier(ResultModifierType type) : type(type) {}
  virtual ~ResultModifier() = default;

  ResultModifierType type;

 public:
  //! Returns true if the two result modifiers are equivalent
  virtual bool Equals(const ResultModifier& other) const;

  //! Create a copy of this ResultModifier
  virtual std::unique_ptr<ResultModifier> Copy() const = 0;

  virtual void Serialize(Serializer& serializer) const;
  static std::unique_ptr<ResultModifier> Deserialize(
    Deserializer& deserializer);

 public:
  template<typename TARGET>
  TARGET& Cast() {
    if (type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast result modifier to type - result modifier type "
        "mismatch");
    }
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    if (type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast result modifier to type - result modifier type "
        "mismatch");
    }
    return reinterpret_cast<const TARGET&>(*this);
  }
};

struct SortOrder {
  OrderType type;
  OrderByNullType nulls;
};

//! Single node in ORDER BY statement
struct OrderByNode {
  OrderByNode(OrderType type, OrderByNullType null_order,
              std::unique_ptr<ParsedExpression> expression)
    : type(type), null_order(null_order), expression(std::move(expression)) {}

  //! Sort order, ASC or DESC
  OrderType type;
  //! The NULL sort order, NULLS_FIRST or NULLS_LAST
  OrderByNullType null_order;
  //! Expression to order by
  std::unique_ptr<ParsedExpression> expression;

 public:
  bool operator==(const OrderByNode& other) const;
  template<typename H>
  friend H AbslHashValue(H state, const OrderByNode& order) {
    return H::combine(std::move(state), order.type, order.null_order,
                      order.expression);
  }

  std::string ToString() const;
  static bool ListEquals(const std::vector<OrderByNode>& left,
                         const std::vector<OrderByNode>& right);

  void Serialize(Serializer& serializer) const;
  static OrderByNode Deserialize(Deserializer& deserializer);
};

class LimitModifier : public ResultModifier {
 public:
  static constexpr const ResultModifierType TYPE =
    ResultModifierType::LIMIT_MODIFIER;

 public:
  LimitModifier() : ResultModifier(ResultModifierType::LIMIT_MODIFIER) {}

  //! Limit type (row count or percentage)
  LimitValueType limit_type = LimitValueType::ROW_COUNT;
  //! LIMIT
  std::unique_ptr<ParsedExpression> limit;
  //! OFFSET
  std::unique_ptr<ParsedExpression> offset;

 public:
  bool Equals(const ResultModifier& other) const override;
  std::unique_ptr<ResultModifier> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ResultModifier> Deserialize(
    Deserializer& deserializer);
};

class OrderModifier : public ResultModifier {
 public:
  static constexpr const ResultModifierType TYPE =
    ResultModifierType::ORDER_MODIFIER;

 public:
  OrderModifier() : ResultModifier(ResultModifierType::ORDER_MODIFIER) {}

  //! List of order nodes
  std::vector<OrderByNode> orders;

 public:
  bool Equals(const ResultModifier& other) const override;
  template<typename H>
  friend H AbslHashValue(H state,
                         const std::unique_ptr<OrderModifier>& modifier) {
    return modifier ? H::combine(std::move(state), true, modifier->orders)
                    : H::combine(std::move(state), false);
  }
  std::unique_ptr<ResultModifier> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ResultModifier> Deserialize(
    Deserializer& deserializer);

  static bool Equals(const std::unique_ptr<OrderModifier>& left,
                     const std::unique_ptr<OrderModifier>& right);
};

class DistinctModifier : public ResultModifier {
 public:
  static constexpr const ResultModifierType TYPE =
    ResultModifierType::DISTINCT_MODIFIER;

 public:
  DistinctModifier() : ResultModifier(ResultModifierType::DISTINCT_MODIFIER) {}

  //! list of distinct on targets (if any)
  std::vector<std::unique_ptr<ParsedExpression>> distinct_on_targets;

 public:
  bool Equals(const ResultModifier& other) const override;
  std::unique_ptr<ResultModifier> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ResultModifier> Deserialize(
    Deserializer& deserializer);
};

}  // namespace duckdb
