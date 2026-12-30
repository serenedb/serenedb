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

#include "iresearch/types/logical_type.hpp"
#include "server/parser/base_expression.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

class BaseStatistics;

enum class RewriteGuard : uint8_t {
  NONE,
  SCORED,
  FIXED_CHILDREN,
  DERIVED,
};

//!  The Expression class represents a bound Expression with a return type
class Expression : public BaseExpression {
 public:
  Expression(ExpressionType type, ExpressionClass expression_class,
             LogicalType return_type);
  ~Expression() override;

 protected:
  RewriteGuard rewrite_guard = RewriteGuard::NONE;
  bool is_group_key = false;
  //! The return type of the expression
  LogicalType return_type;

 protected:
  //! Expression statistics (if any) - ONLY USED FOR VERIFICATION
  std::unique_ptr<BaseStatistics> verification_stats;

 public:
  const LogicalType& GetReturnType() const { return return_type; }
  virtual void SetReturnType(LogicalType type) {
    return_type = std::move(type);
  }

  RewriteGuard GetRewriteGuard() const { return rewrite_guard; }
  void SetRewriteGuard(RewriteGuard guard) { rewrite_guard = guard; }
  bool IsGroupKey() const { return is_group_key; }
  void SetGroupKey(bool is_key) { is_group_key = is_key; }
  bool IsScored() const;

  //! Preserve the SQL result type when replacing an expression with an
  //! equivalent value.
  static std::unique_ptr<Expression> PreserveReturnType(
    const LogicalType& type, std::unique_ptr<Expression> replacement);

  const std::unique_ptr<BaseStatistics>& GetVerificationStats() const {
    return verification_stats;
  }
  void SetVerificationStats(std::unique_ptr<BaseStatistics> stats);

  bool IsAggregate() const override;
  bool IsWindow() const override;
  bool HasSubquery() const override;
  bool IsScalar() const override;
  bool HasParameter() const override;

  bool IsVolatile() const;
  template<typename F>
  bool IsVolatile(F&& child_is_volatile) const;
  virtual bool IsConsistent() const;
  virtual bool PropagatesNullValues() const;
  virtual bool IsFoldable() const;
  static bool IsNeverFoldable(ExpressionClass expression_class);
  virtual bool CanThrow() const;
  bool IsObservable() const { return CanThrow() || IsVolatile(); }
  virtual bool RequiresOrderedExecution() const;
  virtual bool IsParallelUnsafe() const;

  hash_t Hash() const;
  template<typename F>
  hash_t Hash(F&& child_hash) const;

  bool Equals(const BaseExpression& other) const override {
    if (!BaseExpression::Equals(other)) {
      return false;
    }
    return return_type ==
           reinterpret_cast<const Expression&>(other).return_type;
  }
  static bool Equals(const Expression& left, const Expression& right) {
    return left.Equals(right);
  }
  static bool Equals(const std::unique_ptr<Expression>& left,
                     const std::unique_ptr<Expression>& right);
  static bool ListEquals(const std::vector<std::unique_ptr<Expression>>& left,
                         const std::vector<std::unique_ptr<Expression>>& right);
  //! Create a copy of this expression
  virtual std::unique_ptr<Expression> Copy() const = 0;

  virtual void Serialize(Serializer& serializer) const;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 protected:
  virtual bool IsNodeVolatile() const { return false; }
  hash_t NodeHash() const override;

  //! Copy base Expression properties from another expression to this one,
  //! used in Copy method
  void CopyProperties(const Expression& other) {
    type = other.type;
    expression_class = other.expression_class;
    alias = other.alias;
    SetReturnType(other.return_type);
    rewrite_guard = other.rewrite_guard;
    query_location = other.query_location;
  }
};

}  // namespace duckdb
