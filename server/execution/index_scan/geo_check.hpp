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

#include <memory>
#include <string>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace sdb::connector {

std::string DescribeGeoCheck(const duckdb::Expression& matches);

class GeoPredicateCheck final : public irs::GeoCheck {
 public:
  GeoPredicateCheck(duckdb::ClientContext& context,
                    std::unique_ptr<duckdb::Expression> matches,
                    bool matches_null);

  std::unique_ptr<Worker> Start(const Source& source) const final;
  bool MatchesNull() const final { return _matches_null; }
  bool Equals(const irs::GeoCheck& other) const final;

  const duckdb::Expression& Matches() const noexcept { return *_filter->expr; }
  const std::shared_ptr<const duckdb::ExpressionFilter>& Filter()
    const noexcept {
    return _filter;
  }

 private:
  duckdb::ClientContext& _context;
  std::shared_ptr<const duckdb::ExpressionFilter> _filter;
  bool _matches_null;
};

}  // namespace sdb::connector
