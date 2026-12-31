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

#include "server/execution/index_scan/filter_recall.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>

#include <memory>
#include <utility>

#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/index/expression.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::connector {
namespace {

bool HoldsRuntimeFilter(const duckdb::Expression& expr) {
  return (expr.GetExpressionClass() ==
            duckdb::ExpressionClass::BOUND_FUNCTION &&
          duckdb::TableFilterFunctions::IsTableFilterFunction(
            irs::utils::downCast<duckdb::BoundFunctionExpression>(expr)
              .Function())) ||
         duckdb::ExpressionIterator::AnyChild(expr, HoldsRuntimeFilter);
}

uint64_t BytesOf(const duckdb::Value& value) {
  uint64_t bytes = sizeof(value);
  if (value.IsNull()) {
    return bytes;
  }
  const auto type = value.type().InternalType();
  if (type == duckdb::PhysicalType::VARCHAR) {
    bytes += duckdb::StringValue::Get(value).size();
  } else if (value.type().IsNested()) {
    for (const auto& child : type == duckdb::PhysicalType::STRUCT
                               ? duckdb::StructValue::GetChildren(value)
                               : duckdb::ListOrArrayChildren(value)) {
      bytes += BytesOf(child);
    }
  }
  return bytes;
}

uint64_t BytesOf(const duckdb::Expression& expr) {
  uint64_t bytes = sizeof(duckdb::BoundFunctionExpression);
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT) {
    bytes += BytesOf(
      irs::utils::downCast<duckdb::BoundConstantExpression>(expr).GetValue());
  }
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) { bytes += BytesOf(child); });
  return bytes;
}

uint64_t HashOf(const ScanGlobalState::ColFilter& filter) {
  SDB_IF_FAILURE("filter_memory_one_hash") { return 1; }
  return absl::HashOf(filter.field, filter.extract_path, filter.pushed->Hash());
}

class LastingExpression final : public irs::LastingFilter {
 public:
  LastingExpression(const duckdb::Expression& expr, uint64_t hash)
    : LastingFilter{hash}, _expr{&expr} {}
  LastingExpression(std::unique_ptr<duckdb::Expression> expr, uint64_t hash)
    : LastingFilter{hash}, _expr{expr.get()}, _owned{std::move(expr)} {}

  bool Equals(const irs::LastingFilter& other) const final {
    return _expr->Equals(*irs::utils::downCast<LastingExpression>(other)._expr);
  }

  std::shared_ptr<const irs::LastingFilter> Share() const final {
    return _shared.Get(
      [&] { return std::make_shared<LastingExpression>(_expr->Copy(), hash); });
  }

  uint64_t Bytes() const final { return BytesOf(*_expr); }

 private:
  const duckdb::Expression* _expr;
  std::unique_ptr<duckdb::Expression> _owned;
  irs::Lazy<std::shared_ptr<const irs::LastingFilter>> _shared;
};

std::unique_ptr<const irs::LastingFilter> ToLastingFilter(
  const ScanGlobalState::ColFilter& filter) {
  const auto& expr = *filter.pushed;
  if (!expr.IsConsistent() || expr.HasParameter() || HoldsRuntimeFilter(expr) ||
      !ComputedFromRowAlone(expr)) {
    return nullptr;
  }
  return std::make_unique<LastingExpression>(expr, HashOf(filter));
}

bool LargeEnough(const irs::SegmentView& segment) {
  return irs::FilterMemory::Fits(segment.Docs());
}

irs::NotesFor NotesOf(const ScanGlobalState& scan,
                      irs::ColFilterStateCache& states) {
  uint64_t filters = 0;
  bool fast = true;
  for (const auto& cf : scan.col_filters) {
    if (cf.lasting) {
      filters += cf.lasting->hash;
      fast =
        fast && (cf.split || duckdb::ExpressionFilterState::IsFast(
                               states.State(*scan.client_context, *cf.filter)));
    }
  }
  if (!fast) {
    return irs::NotesFor::EachFilter;
  }
  const auto first = absl::c_find_if(scan.reader, LargeEnough);
  return first->Base().Reader().Filters().CameBefore(filters)
           ? irs::NotesFor::AllFilters
           : irs::NotesFor::Nothing;
}

bool ReadsEveryRow(const ScanGlobalState& scan) {
  return scan.Bind().ReadsEveryRow() && !scan.sampling.do_system_sample &&
         scan.pushed_filters->GetMultiColumnFilters().empty() &&
         absl::c_all_of(scan.col_filters,
                        [](const ScanGlobalState::ColFilter& cf) {
                          return cf.lasting != nullptr;
                        });
}

}  // namespace

void FilterRecall::Start(ScanGlobalState& scan,
                         irs::ColFilterStateCache& states) {
  if (absl::c_none_of(scan.reader, LargeEnough) ||
      !duckdb::Settings::Get<"sdb_filter_cache", bool>(*scan.client_context)) {
    return;
  }
  for (auto& cf : scan.col_filters) {
    if (cf.pushed) {
      cf.lasting = ToLastingFilter(cf);
    }
    if (cf.lasting) {
      _filter_bits |= irs::FilterMemory::Bit(*cf.lasting);
    }
  }
  if (_filter_bits != 0) {
    _notes_for = NotesOf(scan, states);
    _every_row = ReadsEveryRow(scan);
    _segments = std::vector<Segment>(scan.total_segments);
  }
}

bool FilterRecall::TakesNotes() const noexcept {
  if (_notes_for == irs::NotesFor::Nothing || _every_row) {
    return _notes_for != irs::NotesFor::Nothing;
  }
  const auto asked = _asked.fetch_add(1, std::memory_order_relaxed) + 1;
  const auto futile = _futile.load(std::memory_order_relaxed);
  return futile < 64 && asked >> futile != 0;
}

const irs::EmptyRowsPtr* FilterRecall::Ask(
  const irs::SegmentView& segment, uint32_t seg,
  std::span<const irs::ColFilterSpec> filters) const {
  auto& memory = segment.Base().Reader().Filters();
  const bool takes_notes = TakesNotes();
  uint64_t hash = 0;
  if (takes_notes || memory.MayKnow(_filter_bits)) {
    for (const auto& filter : filters) {
      hash += filter.lasting ? filter.lasting->hash : 0;
    }
  }
  if (hash != 0 && !memory.FindsNothing(hash)) {
    auto known = std::make_shared<const irs::EmptyRows>(
      memory, irs::LastingFilters(filters), hash, segment.Docs(),
      takes_notes ? _notes_for : irs::NotesFor::Nothing);
    if (known->Any() || known->CountNotes() != 0) {
      return &_segments[seg].known.Keep(std::move(known));
    }
  }
  _segments[seg].nothing.store(true, std::memory_order_relaxed);
  return nullptr;
}

bool FilterRecall::FindEmptyRowGroups(
  const irs::SegmentView& segment, uint32_t seg,
  std::span<const irs::ColFilterSpec> filters, uint64_t row_group_size) {
  const auto* known = Known(segment, seg, filters);
  if (!known) {
    return false;
  }
  const SegmentRowGroups groups{segment, row_group_size};
  auto& empty = _segments[seg].empty_row_groups;
  for (uint32_t rg = 0; rg != groups.Count(); ++rg) {
    empty += (*known)->Hold(groups.Begin(rg), groups.End(rg));
  }
  return empty != 0;
}

void FilterRecall::FinishUnit(std::optional<bool> learned) noexcept {
  if (!learned || _every_row) {
    return;
  }
  if (*learned) {
    _futile.store(0, std::memory_order_relaxed);
  } else {
    _futile.fetch_add(1, std::memory_order_relaxed);
  }
}

void FilterRecall::FinishSegment(uint32_t seg, bool asked_later) {
  if (!Active()) {
    return;
  }
  auto& known = _segments[seg].known;
  if (const auto* rows = known.TryGet(); rows && _every_row) {
    (*rows)->Complete();
  }
  if (!asked_later) {
    known.Reset();
  }
}

}  // namespace sdb::connector
