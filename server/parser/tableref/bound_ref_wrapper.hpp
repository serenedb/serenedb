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

#include "server/parser/tableref.hpp"
#include "server/planner/binder.hpp"

namespace duckdb {

//! Represents an already bound table ref - used during binding only
class BoundRefWrapper : public TableRef {
 public:
  static constexpr const TableReferenceType TYPE =
    TableReferenceType::BOUND_TABLE_REF;

 public:
  BoundRefWrapper(BoundStatement bound_ref_p, std::shared_ptr<Binder> binder_p)
    : TableRef(TableReferenceType::BOUND_TABLE_REF),
      bound_ref(std::move(bound_ref_p)),
      binder(std::move(binder_p)) {}

  //! The bound reference object
  BoundStatement bound_ref;
  //! The binder that was used to bind this table ref
  std::shared_ptr<Binder> binder;

 public:
  std::string ToString() const override;
  bool Equals(const TableRef& other_p) const override;
  std::unique_ptr<TableRef> Copy() const override;
  void Serialize(Serializer& serializer) const override;
};

}  // namespace duckdb
