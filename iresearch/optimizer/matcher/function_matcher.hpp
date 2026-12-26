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

#include <absl/algorithm/container.h>

#include <memory>
#include <span>
#include <string_view>

#include "iresearch/common/common.hpp"
#include "iresearch/common/identifier.hpp"

namespace duckdb {

//! The FunctionMatcher class contains a set of matchers that can be used to
//! pattern match specific functions
class FunctionMatcher {
 public:
  virtual ~FunctionMatcher() = default;

  virtual bool Match(const Identifier& name) = 0;

  static bool Match(std::unique_ptr<FunctionMatcher>& matcher,
                    const Identifier& name) {
    if (!matcher) {
      return true;
    }
    return matcher->Match(name);
  }
};

//! The SpecificFunctionMatcher class matches a single specified function name
class SpecificFunctionMatcher : public FunctionMatcher {
 public:
  explicit SpecificFunctionMatcher(Identifier name_p)
    : name(std::move(name_p)) {}

  bool Match(const Identifier& matched_name) override {
    return matched_name == this->name;
  }

 private:
  Identifier name;
};

//! The ManyFunctionMatcher class matches a set of functions.
//! It only references the set - pass storage that outlives the matcher (e.g. a
//! function-local static).
class ManyFunctionMatcher : public FunctionMatcher {
 public:
  explicit ManyFunctionMatcher(std::span<const std::string_view> names_p)
    : names(names_p) {}

  bool Match(const Identifier& name) override {
    return absl::c_linear_search(names, std::string_view{name});
  }

 private:
  std::span<const std::string_view> names;
};

}  // namespace duckdb
