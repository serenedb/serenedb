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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"

namespace tests::codecs {

struct ColumnUnderTest {
  const irs::SegmentReader& reader;
  irs::ReadContext& ctx;
  const irs::ColumnReader& column;
  const std::vector<duckdb::Value>& rows;
  uint32_t rg_size;
  irs::ScanColumn output{};

  duckdb::LogicalType Type() const { return output.Type(column.Type()); }
  uint64_t Rows() const noexcept { return rows.size(); }

  irs::ColumnReader::ScanState Open() const {
    auto state = column.InitScan(ctx);
    state.column = output;
    return state;
  }
};

struct PickedRows {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

inline void ExpectRow(const ColumnUnderTest& c, const duckdb::Vector& out,
                      duckdb::idx_t k, uint64_t g) {
  const auto got = out.GetValue(k);
  ASSERT_TRUE(duckdb::Value::NotDistinctFrom(got, c.rows[g]))
    << "row " << g << ": " << got.ToString() << " != " << c.rows[g].ToString();
}

inline void CheckWholeScan(const ColumnUnderTest& c) {
  auto state = c.Open();
  for (uint64_t pos = 0; pos < c.Rows();) {
    const auto take =
      std::min<duckdb::idx_t>(c.Rows() - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
    c.column.Scan(state, out, take);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, k, pos + k));
    }
    pos += take;
  }
}

inline void CheckScans(const ColumnUnderTest& c) {
  ASSERT_NO_FATAL_FAILURE(CheckWholeScan(c));
  if (c.Type().InternalType() == duckdb::PhysicalType::VARCHAR) {
    auto state = c.Open();
    std::vector<duckdb::Vector> kept;
    kept.reserve((c.Rows() + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE);
    for (uint64_t pos = 0; pos < c.Rows(); pos += STANDARD_VECTOR_SIZE) {
      const auto take =
        std::min<duckdb::idx_t>(c.Rows() - pos, STANDARD_VECTOR_SIZE);
      auto& out = kept.emplace_back(c.Type(), STANDARD_VECTOR_SIZE);
      c.column.Scan(state, out, take);
      out.Flatten();
    }
    for (size_t v = 0; v < kept.size(); ++v) {
      const uint64_t pos = v * STANDARD_VECTOR_SIZE;
      const auto take =
        std::min<duckdb::idx_t>(c.Rows() - pos, STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(c, kept[v], k, pos + k));
      }
    }
  }
  for (const uint64_t skip : {uint64_t{5}, uint64_t{STANDARD_VECTOR_SIZE},
                              uint64_t{c.rg_size} + 100}) {
    if (skip >= c.Rows()) {
      continue;
    }
    auto state = c.Open();
    c.column.Skip(state, skip);
    for (uint64_t pos = skip; pos < c.Rows();) {
      const auto take = std::min<duckdb::idx_t>(c.Rows() - pos, 700);
      duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
      duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
      c.column.ScanCount(state, out, take, 3);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, 3 + k, pos + k));
      }
      pos += take;
      if (pos + 900 < c.Rows()) {
        c.column.Skip(state, 900);
        pos += 900;
      }
    }
  }
  if (c.Rows() <= 5) {
    return;
  }
  auto state = c.Open();
  c.column.Skip(state, 5);
  for (uint64_t pos = 5; pos < c.Rows();) {
    const auto take = std::min<duckdb::idx_t>(c.Rows() - pos, 64);
    duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
    c.column.ScanCount(state, out, take, 0);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, k, pos + k));
    }
    pos += take;
  }
}

inline void CheckGathers(const ColumnUnderTest& c) {
  for (const uint64_t step :
       {uint64_t{1}, uint64_t{3}, uint64_t{41}, uint64_t{700}}) {
    std::vector<uint64_t> picked;
    for (uint64_t g = step / 2; g < c.Rows(); g += step) {
      picked.push_back(g);
    }
    auto state = c.Open();
    for (size_t i = 0; i < picked.size();) {
      const auto take =
        std::min<size_t>(picked.size() - i, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
      duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
      irs::column_internal::GatherRows(c.column, state,
                                       PickedRows{&picked[i], take}, out, 0,
                                       /*whole_output=*/true);
      for (size_t k = 0; k < take; ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, k, picked[i + k]));
      }
      i += take;
    }
  }
}

inline void CheckSelections(const ColumnUnderTest& c) {
  for (const bool dense : {true, false}) {
    for (const duckdb::idx_t stride :
         {duckdb::idx_t{2}, duckdb::idx_t{9}, duckdb::idx_t{20},
          duckdb::idx_t{41}, duckdb::idx_t{300}, duckdb::idx_t{1500}}) {
      auto state = c.Open();
      for (uint64_t anchor = 0; anchor < c.Rows();
           anchor += STANDARD_VECTOR_SIZE) {
        const auto span =
          std::min<uint64_t>(c.Rows() - anchor, STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        duckdb::idx_t hits = 0;
        for (duckdb::idx_t i = stride / 2; i < span; i += stride) {
          sel.set_index(hits++, i);
        }
        if (hits == 0) {
          continue;
        }
        duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
        if (dense) {
          c.column.GatherDense(state, anchor, sel, hits, span, out);
        } else {
          c.column.GatherScatter(state, anchor, sel, hits, out, 0);
        }
        for (duckdb::idx_t k = 0; k < hits; ++k) {
          ASSERT_NO_FATAL_FAILURE(
            ExpectRow(c, out, k, anchor + sel.get_index(k)));
        }
      }
    }
  }
}

inline void CheckAlternatingReads(const ColumnUnderTest& c) {
  auto state = c.Open();
  uint64_t done = 0;
  for (uint64_t round = 0;; ++round) {
    const uint64_t pos = c.column.GatherCursor(state);
    if (pos >= c.Rows()) {
      return;
    }
    if (round != 0) {
      ASSERT_LT(done, pos);
    }
    done = pos;
    const auto left = c.Rows() - pos;
    duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
    if (round % 3 == 0) {
      std::vector<uint64_t> picked{pos + std::min(left - 1, round % 5)};
      while (picked.size() != 40 && picked.back() + 71 < c.Rows()) {
        picked.push_back(picked.back() + 71);
      }
      irs::column_internal::GatherRows(c.column, state,
                                       PickedRows{picked.data(), picked.size()},
                                       out, 0, /*whole_output=*/true);
      for (size_t k = 0; k != picked.size(); ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, k, picked[k]));
      }
    } else if (round % 3 == 1) {
      const auto take = std::min<duckdb::idx_t>(left, 900);
      c.column.ScanCount(state, out, take, 0);
      for (duckdb::idx_t k = 0; k != take; ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, k, pos + k));
      }
    } else {
      const auto span = std::min<duckdb::idx_t>(left, STANDARD_VECTOR_SIZE);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t hits = 0;
      for (duckdb::idx_t i = 0; i < span; i += 3) {
        sel.set_index(hits++, i);
      }
      c.column.GatherDense(state, pos, sel, hits, span, out);
      for (duckdb::idx_t k = 0; k != hits; ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, k, pos + 3 * k));
      }
    }
  }
}

inline void CheckPoints(const ColumnUnderTest& c) {
  std::vector<uint64_t> order;
  for (uint64_t g = 0; g < c.Rows(); g += 3) {
    order.push_back(g);
  }
  std::shuffle(order.begin(), order.end(), std::mt19937_64{42});
  for (uint64_t g = c.Rows(); g-- > 0;) {
    order.push_back(g);
  }
  for (uint64_t g = 0; g < c.Rows(); g += 2) {
    order.push_back(g);
  }
  {
    irs::ColumnReader::PointReader reader{c.reader, c.column, false, c.output};
    duckdb::Vector out{c.Type(), 1};
    for (const auto g : order) {
      duckdb::FlatVector::ValidityMutable(out).Reset();
      const bool valid = reader.FetchRow(g, out, 0);
      ASSERT_EQ(valid, !c.rows[g].IsNull()) << "row " << g;
      if (valid) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(c, out, 0, g));
      }
    }
  }
  irs::ColumnReader::PointReader cursor{c.reader, c.column, false, c.output};
  constexpr duckdb::idx_t kOffset = 5;
  for (const uint64_t step :
       {uint64_t{1}, uint64_t{7}, uint64_t{97}, uint64_t{300}}) {
    std::vector<irs::doc_id_t> batch;
    for (uint64_t g = step / 2; g < c.Rows(); g += step) {
      batch.push_back(g);
      if (batch.size() + kOffset < STANDARD_VECTOR_SIZE &&
          g + step < c.Rows()) {
        continue;
      }
      duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
      cursor.FetchRows(batch, out, kOffset);
      for (size_t k = 0; k < batch.size(); ++k) {
        ASSERT_NO_FATAL_FAILURE(
          ExpectRow(c, out, kOffset + k, static_cast<uint32_t>(batch[k])));
      }
      batch.clear();
    }
  }
}

struct FilterForm {
  using Passes = tests::RowwiseFilter::Passes;

  std::string name;
  tests::ColumnFilter filter;
  Passes passes;
  irs::NullCheckKind null_check = irs::NullCheckKind::None;
};

inline bool Holds(duckdb::ExpressionType cmp, const duckdb::Value& v,
                  const duckdb::Value& key) {
  using enum duckdb::ExpressionType;
  if (v.IsNull() || key.IsNull()) {
    return false;
  }
  switch (cmp) {
    case COMPARE_EQUAL:
      return duckdb::ValueOperations::Equals(v, key);
    case COMPARE_NOTEQUAL:
      return !duckdb::ValueOperations::Equals(v, key);
    case COMPARE_LESSTHAN:
      return duckdb::ValueOperations::LessThan(v, key);
    case COMPARE_LESSTHANOREQUALTO:
      return duckdb::ValueOperations::LessThanEquals(v, key);
    case COMPARE_GREATERTHAN:
      return duckdb::ValueOperations::GreaterThan(v, key);
    default:
      return duckdb::ValueOperations::GreaterThanEquals(v, key);
  }
}

inline std::vector<FilterForm> FilterForms(const duckdb::LogicalType& type,
                                           const duckdb::Value& lo,
                                           const duckdb::Value& hi,
                                           const duckdb::Value& mid) {
  using enum duckdb::ExpressionType;
  using Passes = FilterForm::Passes;
  using duckdb::Value;
  const auto compare = [&](duckdb::ExpressionType cmp, const Value& key) {
    return FilterForm{
      "", tests::Compared(cmp, key),
      [cmp, key](const Value& v) { return Holds(cmp, v, key); }};
  };
  const auto rowwise = [&](Passes passes) {
    return FilterForm{"", tests::Rowwise(passes), passes};
  };
  const auto null = [&](bool is_null) {
    return FilterForm{"", tests::NullChecked(is_null),
                      [=](const Value& v) { return v.IsNull() == is_null; }};
  };
  const auto outside = [&] {
    return rowwise([lo, hi](const Value& v) {
      return Holds(COMPARE_NOTEQUAL, v, lo) && Holds(COMPARE_NOTEQUAL, v, hi);
    });
  };
  const auto both = [](FilterForm a, FilterForm b) {
    return FilterForm{"", tests::Both(std::move(a.filter), std::move(b.filter)),
                      [a = std::move(a.passes), b = std::move(b.passes)](
                        const Value& v) { return a(v) && b(v); }};
  };
  const auto either = [](FilterForm a, FilterForm b) {
    return FilterForm{
      "", tests::Either(std::move(a.filter), std::move(b.filter)),
      [a = std::move(a.passes), b = std::move(b.passes)](const Value& v) {
        return a(v) || b(v);
      }};
  };
  std::vector<FilterForm> forms;
  const auto add = [&](std::string name, FilterForm form,
                       irs::NullCheckKind check = irs::NullCheckKind::None) {
    form.name = std::move(name);
    form.null_check = check;
    forms.push_back(std::move(form));
  };
  for (const auto cmp : {COMPARE_EQUAL, COMPARE_NOTEQUAL, COMPARE_LESSTHAN,
                         COMPARE_LESSTHANOREQUALTO, COMPARE_GREATERTHAN,
                         COMPARE_GREATERTHANOREQUALTO}) {
    const auto name = duckdb::ExpressionTypeToString(cmp);
    add(absl::StrCat(name, " a value"), compare(cmp, mid));
    add(absl::StrCat(name, " the least"), compare(cmp, lo));
    add(absl::StrCat(name, " the most"), compare(cmp, hi));
  }
  add("equals null", compare(COMPARE_EQUAL, Value{type}));
  add("distinct from a value",
      rowwise([lo](const Value& v) { return !Value::NotDistinctFrom(v, lo); }));
  add("is null", null(true));
  add("is null, checked on validity alone", null(true),
      irs::NullCheckKind::IsNull);
  add("is not null", null(false));
  add("is not null, checked on validity alone", null(false),
      irs::NullCheckKind::IsNotNull);
  add("inside a list", FilterForm{"", tests::AnyOf(type, {lo, hi, mid}),
                                  [lo, hi, mid](const Value& v) {
                                    return Holds(COMPARE_EQUAL, v, lo) ||
                                           Holds(COMPARE_EQUAL, v, hi) ||
                                           Holds(COMPARE_EQUAL, v, mid);
                                  }});
  add("outside a list", outside());
  add("no value", rowwise([](const Value&) { return false; }));
  add("a range", both(compare(COMPARE_GREATERTHANOREQUALTO, lo),
                      compare(COMPARE_LESSTHAN, hi)));
  add("either value",
      either(compare(COMPARE_EQUAL, lo), compare(COMPARE_EQUAL, hi)));
  add("a value or outside a list",
      either(compare(COMPARE_EQUAL, lo), outside()));
  add("outside a list and not a value",
      both(outside(), compare(COMPARE_NOTEQUAL, lo)));
  add("null or a value", either(null(true), compare(COMPARE_EQUAL, lo)));
  add("not null and not a value",
      both(null(false), compare(COMPARE_NOTEQUAL, lo)));
  return forms;
}

struct FilterWalk {
  uint64_t first = 0;
  duckdb::idx_t span = STANDARD_VECTOR_SIZE;
  duckdb::idx_t stride = 1;
  bool every_row_at_times = false;
};

inline constexpr std::array kFilterWalks{
  FilterWalk{},
  FilterWalk{.stride = 5},
  FilterWalk{.stride = 5, .every_row_at_times = true},
  FilterWalk{.first = 37, .span = 1400, .stride = 3},
  FilterWalk{.first = 611, .span = 1999, .stride = 700},
};

inline void CheckFilter(const ColumnUnderTest& c, const FilterForm& form,
                        bool filter_only = false) {
  std::vector<bool> expected(c.Rows());
  for (size_t g = 0; g < c.Rows(); ++g) {
    expected[g] = form.passes(c.rows[g]);
  }
  const auto filter_state = form.filter.State();
  for (const auto& walk : kFilterWalks) {
    auto state = c.Open();
    state.st.filter_only = filter_only;
    for (uint64_t anchor = walk.first; anchor < c.Rows(); anchor += walk.span) {
      const bool every_row =
        walk.every_row_at_times && anchor / walk.span % 4 == 3;
      const duckdb::idx_t stride = every_row ? 1 : walk.stride;
      const auto span = std::min<uint64_t>(c.Rows() - anchor, walk.span);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t count = 0;
      for (duckdb::idx_t i = 0; i < span; i += stride) {
        sel.set_index(count++, i);
      }
      duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
      const auto kept = c.column.GatherFilter(
        state, anchor, span, sel, count, *filter_state, form.null_check, out);
      duckdb::idx_t next = 0;
      for (duckdb::idx_t i = 0; i < span; i += stride) {
        const bool got = next < kept && sel.get_index(next) == i;
        next += got ? 1 : 0;
        ASSERT_EQ(expected[anchor + i], got)
          << "row " << anchor + i << " value " << c.rows[anchor + i].ToString()
          << " stride " << stride;
        if (got && !filter_only &&
            form.null_check == irs::NullCheckKind::None) {
          ASSERT_TRUE(
            duckdb::Value::NotDistinctFrom(out.GetValue(i), c.rows[anchor + i]))
            << "row " << anchor + i << " holds " << out.GetValue(i).ToString()
            << " for " << c.rows[anchor + i].ToString() << " stride " << stride;
        }
      }
      ASSERT_EQ(next, kept);
    }
  }
}

inline void CheckCounts(const ColumnUnderTest& c, const FilterForm& form) {
  if (!c.column.OnlyStored()) {
    return;
  }
  std::vector<bool> expected(c.Rows());
  for (size_t g = 0; g < c.Rows(); ++g) {
    expected[g] = form.passes(c.rows[g]);
  }
  const auto filter_state = form.filter.State();
  if (filter_state->can_throw || form.null_check != irs::NullCheckKind::None) {
    return;
  }
  for (const uint64_t most : {uint64_t{700}, uint64_t{5000}, c.Rows()}) {
    auto state = c.Open();
    state.st.filter_only = true;
    for (uint64_t first = 0; first < c.Rows();) {
      const auto rows = std::min(most, c.column.Locate(first).end - first);
      uint64_t passing = 0;
      if (c.column.CountFilter(state, first, rows, *filter_state, passing)) {
        const auto from = expected.begin() + static_cast<ptrdiff_t>(first);
        ASSERT_EQ(std::count(from, from + static_cast<ptrdiff_t>(rows), true),
                  passing)
          << rows << " rows from row " << first;
      }
      first += rows;
    }
  }
  for (const duckdb::idx_t span :
       {duckdb::idx_t{STANDARD_VECTOR_SIZE}, duckdb::idx_t{300}}) {
    auto state = c.Open();
    for (uint64_t row = 0; row < c.Rows();) {
      const auto live = c.column.NextLive(state, row, *filter_state);
      ASSERT_LE(row, live);
      ASSERT_LE(live, c.Rows());
      for (; row != live; ++row) {
        ASSERT_FALSE(expected[row]) << "row " << row << " was left out";
      }
      if (row == c.Rows()) {
        break;
      }
      const auto take =
        std::min<uint64_t>(span, c.column.Locate(row).end - row);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
      const auto kept =
        c.column.GatherFilter(state, row, take, sel, take, *filter_state,
                              irs::NullCheckKind::None, out);
      duckdb::idx_t next = 0;
      for (duckdb::idx_t i = 0; i < take; ++i) {
        const bool got =
          kept == take || (next < kept && sel.get_index(next) == i);
        next += got ? 1 : 0;
        ASSERT_EQ(expected[row + i], got) << "row " << row + i;
      }
      row += take;
    }
  }
}

inline void CheckFilterForms(const ColumnUnderTest& c) {
  duckdb::Value lo;
  duckdb::Value hi;
  duckdb::Value mid;
  bool any = false;
  for (uint64_t g = 0; g < c.Rows(); g += 7) {
    const auto& v = c.rows[g];
    if (v.IsNull()) {
      continue;
    }
    if (!any || duckdb::ValueOperations::LessThan(v, lo)) {
      lo = v;
    }
    if (!any || duckdb::ValueOperations::GreaterThan(v, hi)) {
      hi = v;
    }
    if (!any || g <= c.Rows() / 2) {
      mid = v;
    }
    any = true;
  }
  if (!any) {
    lo = hi = mid = SomeValue(c.Type());
  }
  for (const auto& form : FilterForms(c.Type(), lo, hi, mid)) {
    {
      SCOPED_TRACE(absl::StrCat(form.name, ", counted"));
      ASSERT_NO_FATAL_FAILURE(CheckCounts(c, form));
    }
    for (const bool filter_only : {false, true}) {
      SCOPED_TRACE(
        absl::StrCat(form.name, filter_only ? ", only the rows" : ""));
      ASSERT_NO_FATAL_FAILURE(CheckFilter(c, form, filter_only));
    }
  }
}

inline void CheckEveryRead(const ColumnUnderTest& c) {
  ASSERT_EQ(c.Rows(), c.column.RowCount());
  ASSERT_NO_FATAL_FAILURE(CheckScans(c));
  ASSERT_NO_FATAL_FAILURE(CheckGathers(c));
  ASSERT_NO_FATAL_FAILURE(CheckSelections(c));
  ASSERT_NO_FATAL_FAILURE(CheckAlternatingReads(c));
  if (c.Type().IsNested()) {
    return;
  }
  ASSERT_NO_FATAL_FAILURE(CheckPoints(c));
  ASSERT_NO_FATAL_FAILURE(CheckFilterForms(c));
}

}  // namespace tests::codecs
