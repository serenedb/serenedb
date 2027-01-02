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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/function/table/listing_function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/get.hpp"

namespace duckdb {
namespace {

using irs::geo::CoordinateSystem;
using irs::utils::downCast;

struct ListedSystem {
  std::string Text(CoordinateSystem::Format format) const {
    return is_ogc ? system.OgcText(format) : system.Text(format);
  }
  std::string_view Authority() const {
    return is_ogc ? "OGC" : system.Authority();
  }
  std::string Code() const {
    return is_ogc ? std::string{system.OgcCode()} : absl::StrCat(system.Srid());
  }
  std::string Name() const {
    return is_ogc ? absl::StrCat(system.Name(), " (", system.OgcCode(), ")")
                  : std::string{system.Name()};
  }

  CoordinateSystem system;
  bool is_ogc = false;
};

struct SystemsBindData final : TableFunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<SystemsBindData>(*this);
  }
  bool Equals(const FunctionData& other) const final {
    return srid == downCast<SystemsBindData>(other).srid;
  }

  std::optional<int64_t> srid;
};

constexpr std::string_view kSridColumn = "srid";

std::optional<std::string> TextOf(const ListedSystem& row,
                                  CoordinateSystem::Format format) {
  auto text = row.Text(format);
  return text.empty() ? std::nullopt : std::optional{std::move(text)};
}

double Degrees(int16_t hundredths) { return hundredths / 100.0; }

constexpr std::tuple kSystemColumns{
  Col{"crs_name",
      [](const auto& row) {
        return absl::StrCat(row.Authority(), ":", row.Code());
      }},
  Col{kSridColumn,
      [](const auto& row) { return static_cast<int32_t>(row.system.Srid()); }},
  Col{"auth_name", [](const auto& row) { return row.Authority(); }},
  Col{"auth_code", [](const auto& row) { return row.Code(); }},
  Col{"description", [](const auto& row) { return row.Name(); }},
  Col{"kind",
      [](const auto& row) -> std::string_view {
        switch (row.system.GetKind()) {
          case CoordinateSystem::Kind::Geographic:
            return "geographic";
          case CoordinateSystem::Kind::Geographic3D:
            return "geographic 3D";
          case CoordinateSystem::Kind::Geocentric:
            return "geocentric";
          case CoordinateSystem::Kind::Projected:
            return "projected";
          case CoordinateSystem::Kind::Compound:
            return "compound";
        }
      }},
  Col{"body", [](const auto& row) { return row.system.Body(); }},
  Col{"deprecated", [](const auto& row) { return row.system.IsDeprecated(); }},
  Col{"west",
      [](const auto& row) { return Degrees(row.system.AreaOfUse().west); }},
  Col{"south",
      [](const auto& row) { return Degrees(row.system.AreaOfUse().south); }},
  Col{"east",
      [](const auto& row) { return Degrees(row.system.AreaOfUse().east); }},
  Col{"north",
      [](const auto& row) { return Degrees(row.system.AreaOfUse().north); }},
  Col{"proj",
      [](const auto& row) {
        return TextOf(row, CoordinateSystem::Format::Proj);
      }},
  Col{"wkt1",
      [](const auto& row) {
        return TextOf(row, CoordinateSystem::Format::Wkt1);
      }},
  Col{"wkt2_2019",
      [](const auto& row) {
        return TextOf(row, CoordinateSystem::Format::Wkt2);
      }},
  Col{"projjson",
      [](const auto& row) {
        return TextOf(row, CoordinateSystem::Format::ProjJson);
      }},
};

ListedRows<ListedSystem> ListSystems(ClientContext&,
                                     TableFunctionInitInput& input) {
  std::vector<ListedSystem> rows;
  const auto add = [&](const CoordinateSystem& system) {
    if (!system.OgcCode().empty()) {
      rows.push_back({system, /*is_ogc=*/true});
    }
    rows.push_back({system});
  };
  if (const auto srid = downCast<SystemsBindData>(*input.bind_data).srid) {
    const auto system = *srid > 0 && *srid <= GeoType::kMostSrid
                          ? CoordinateSystem::Find(static_cast<uint32_t>(*srid))
                          : std::nullopt;
    if (system) {
      add(*system);
    }
    return rows;
  }
  const auto count = CoordinateSystem::Count();
  rows.reserve(count);
  for (size_t at = 0; at != count; ++at) {
    add(CoordinateSystem::At(at));
  }
  absl::c_stable_sort(rows, [](const auto& left, const auto& right) {
    return left.system.Srid() < right.system.Srid();
  });
  return rows;
}

std::unique_ptr<FunctionData> BindSystems(ClientContext&,
                                          TableFunctionBindInput&) {
  return std::make_unique<SystemsBindData>();
}

const Expression& WithoutCast(const Expression& expr) {
  return BoundCastExpression::IsCast(expr)
           ? BoundCastExpression::Child(downCast<BoundFunctionExpression>(expr))
           : expr;
}

bool IsSrid(const LogicalGet& get, const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
    return false;
  }
  const auto& binding = downCast<BoundColumnRefExpression>(expr).Binding();
  const auto& ids = get.GetColumnIds();
  return binding.table_index == get.table_index &&
         binding.column_index < ids.size() &&
         !ids[binding.column_index].IsVirtualColumn() &&
         get.names[ids[binding.column_index].GetPrimaryIndex()] == kSridColumn;
}

std::optional<int64_t> IntegerConstant(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return std::nullopt;
  }
  const auto& value = downCast<BoundConstantExpression>(expr).GetValue();
  return !value.IsNull() && value.type().IsIntegral()
           ? std::optional{value.GetValue<int64_t>()}
           : std::nullopt;
}

void PushSrid(ClientContext&, LogicalGet& get, FunctionData* bind_data,
              std::vector<std::unique_ptr<Expression>>& filters) {
  for (const auto& filter : filters) {
    if (filter->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
        filter->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
      continue;
    }
    const auto& equality = downCast<BoundFunctionExpression>(*filter);
    const auto& left = WithoutCast(BoundComparisonExpression::Left(equality));
    const auto& right = WithoutCast(BoundComparisonExpression::Right(equality));
    const auto srid = IsSrid(get, left)    ? IntegerConstant(right)
                      : IsSrid(get, right) ? IntegerConstant(left)
                                           : std::nullopt;
    if (srid) {
      downCast<SystemsBindData>(*bind_data).srid = srid;
    }
  }
}

}  // namespace

TableFunction SdbCoordinateSystems() {
  auto function = ListingFunction<kSystemColumns, ListSystems, BindSystems>(
    "sdb_coordinate_systems");
  function.pushdown_complex_filter = PushSrid;
  return function;
}

}  // namespace duckdb
