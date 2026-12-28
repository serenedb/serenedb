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

#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class ClientContext;

//! The QueryContext wraps an optional client context.
//! It makes query-related information available to operations.
class QueryContext {
 public:
  QueryContext() : context(nullptr) {}
  QueryContext(optional_ptr<ClientContext> context)
    : context(context) {  // NOLINT: allow implicit construction
  }
  QueryContext(ClientContext& context)
    : context(&context) {  // NOLINT: allow implicit construction
  }

 public:
  bool Valid() const { return context != nullptr; }
  optional_ptr<ClientContext> GetClientContext() const { return context; }

 private:
  optional_ptr<ClientContext> context;
};

}  // namespace duckdb
