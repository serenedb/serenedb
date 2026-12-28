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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/vector/flat.hpp"
#include "tests/iresearch/formats/column/codecs/codec_cases.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;

struct Rows {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

class ColCodecPathsTest : public TestBase {
 protected:
  static void ExpectRow(const Case& c, const std::vector<Value>& rows,
                        duckdb::Vector& out, duckdb::idx_t k, uint64_t g) {
    const auto got = out.GetValue(k);
    ASSERT_TRUE(Value::NotDistinctFrom(got, rows[g]))
      << c.name << " row " << g << ": " << got.ToString()
      << " != " << rows[g].ToString();
  }

  static void CheckScans(const Case& c, const std::vector<Value>& rows,
                         irs::SegmentReader& r, const irs::ColumnReader& col) {
    {
      auto state = col.InitScan(r.Ctx());
      for (uint64_t pos = 0; pos < c.rows;) {
        const auto take =
          std::min<duckdb::idx_t>(c.rows - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
        col.Scan(state, out, take);
        for (duckdb::idx_t k = 0; k < take; ++k) {
          ASSERT_NO_FATAL_FAILURE(ExpectRow(c, rows, out, k, pos + k));
        }
        pos += take;
      }
    }
    {
      auto state = col.InitScan(r.Ctx());
      std::vector<duckdb::Vector> kept;
      kept.reserve((c.rows + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE);
      for (uint64_t pos = 0; pos < c.rows; pos += STANDARD_VECTOR_SIZE) {
        const auto take =
          std::min<duckdb::idx_t>(c.rows - pos, STANDARD_VECTOR_SIZE);
        auto& out = kept.emplace_back(c.type, STANDARD_VECTOR_SIZE);
        col.Scan(state, out, take);
        out.Flatten();
      }
      for (size_t v = 0; v < kept.size(); ++v) {
        const uint64_t pos = v * STANDARD_VECTOR_SIZE;
        const auto take =
          std::min<duckdb::idx_t>(c.rows - pos, STANDARD_VECTOR_SIZE);
        for (duckdb::idx_t k = 0; k < take; ++k) {
          ASSERT_NO_FATAL_FAILURE(ExpectRow(c, rows, kept[v], k, pos + k));
        }
      }
    }
    for (const uint64_t skip : {uint64_t{5}, uint64_t{STANDARD_VECTOR_SIZE},
                                uint64_t{c.rg_size + 100}}) {
      auto state = col.InitScan(r.Ctx());
      col.Skip(state, skip);
      for (uint64_t pos = skip; pos < c.rows;) {
        const auto take = std::min<duckdb::idx_t>(c.rows - pos, 700);
        duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
        duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
        col.ScanCount(state, out, take, 3);
        for (duckdb::idx_t k = 0; k < take; ++k) {
          ASSERT_NO_FATAL_FAILURE(ExpectRow(c, rows, out, 3 + k, pos + k));
        }
        pos += take;
        if (pos + 900 < c.rows) {
          col.Skip(state, 900);
          pos += 900;
        }
      }
    }
    auto state = col.InitScan(r.Ctx());
    col.Skip(state, 5);
    for (uint64_t pos = 5; pos < c.rows;) {
      const auto take = std::min<duckdb::idx_t>(c.rows - pos, 64);
      duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
      col.ScanCount(state, out, take, 0);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ASSERT_NO_FATAL_FAILURE(ExpectRow(c, rows, out, k, pos + k));
      }
      pos += take;
    }
  }

  static void CheckGathers(const Case& c, const std::vector<Value>& rows,
                           irs::SegmentReader& r,
                           const irs::ColumnReader& col) {
    for (const uint64_t step :
         {uint64_t{1}, uint64_t{3}, uint64_t{41}, uint64_t{700}}) {
      std::vector<uint64_t> picked;
      for (uint64_t g = step / 2; g < c.rows; g += step) {
        picked.push_back(g);
      }
      auto state = col.InitScan(r.Ctx());
      for (size_t i = 0; i < picked.size();) {
        const auto take =
          std::min<size_t>(picked.size() - i, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
        duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
        const Rows sub{&picked[i], take};
        irs::column_internal::GatherRows(col, state, sub, out, 0,
                                         /*whole_output=*/true);
        for (size_t k = 0; k < take; ++k) {
          ASSERT_NO_FATAL_FAILURE(ExpectRow(c, rows, out, k, picked[i + k]));
        }
        i += take;
      }
    }
  }

  static void CheckSelections(const Case& c, const std::vector<Value>& rows,
                              irs::SegmentReader& r,
                              const irs::ColumnReader& col) {
    for (const bool dense : {true, false}) {
      for (const duckdb::idx_t stride :
           {duckdb::idx_t{2}, duckdb::idx_t{9}, duckdb::idx_t{20},
            duckdb::idx_t{41}, duckdb::idx_t{300}, duckdb::idx_t{1500}}) {
        auto state = col.InitScan(r.Ctx());
        for (uint64_t anchor = 0; anchor < c.rows;
             anchor += STANDARD_VECTOR_SIZE) {
          const auto span =
            std::min<uint64_t>(c.rows - anchor, STANDARD_VECTOR_SIZE);
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          duckdb::idx_t hits = 0;
          for (duckdb::idx_t i = stride / 2; i < span; i += stride) {
            sel.set_index(hits++, i);
          }
          if (hits == 0) {
            continue;
          }
          duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
          if (dense) {
            col.GatherDense(state, anchor, sel, hits, span, out);
          } else {
            col.GatherScatter(state, anchor, sel, hits, out, 0);
          }
          for (duckdb::idx_t k = 0; k < hits; ++k) {
            ASSERT_NO_FATAL_FAILURE(
              ExpectRow(c, rows, out, k, anchor + sel.get_index(k)));
          }
        }
      }
    }
  }

  static void CheckPoints(const Case& c, const std::vector<Value>& rows,
                          irs::SegmentReader& r, const irs::ColumnReader& col) {
    std::vector<uint64_t> order;
    for (uint64_t g = 0; g < c.rows; g += 3) {
      order.push_back(g);
    }
    std::shuffle(order.begin(), order.end(), std::mt19937_64{42});
    for (uint64_t g = c.rows; g-- > 0;) {
      order.push_back(g);
    }
    for (uint64_t g = 0; g < c.rows; g += 2) {
      order.push_back(g);
    }
    {
      irs::ColumnReader::PointReader reader{r, col};
      duckdb::Vector out{c.type, 1};
      for (const auto g : order) {
        duckdb::FlatVector::ValidityMutable(out).Reset();
        const bool valid = reader.FetchRow(g, out, 0);
        ASSERT_EQ(valid, !rows[g].IsNull()) << c.name << " row " << g;
        if (valid) {
          ASSERT_NO_FATAL_FAILURE(ExpectRow(c, rows, out, 0, g));
        }
      }
    }
    irs::ColumnReader::PointReader cursor{r, col};
    constexpr duckdb::idx_t kOffset = 5;
    for (const uint64_t step :
         {uint64_t{1}, uint64_t{7}, uint64_t{97}, uint64_t{300}}) {
      std::vector<irs::doc_id_t> batch;
      for (uint64_t g = step / 2; g < c.rows; g += step) {
        batch.push_back(g);
        if (batch.size() + kOffset < STANDARD_VECTOR_SIZE &&
            g + step < c.rows) {
          continue;
        }
        duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
        cursor.FetchRows(batch, out, kOffset);
        for (size_t k = 0; k < batch.size(); ++k) {
          ASSERT_NO_FATAL_FAILURE(
            ExpectRow(c, rows, out, kOffset + k, batch[k]));
        }
        batch.clear();
      }
    }
  }

  using Passes = tests::RowwiseFilter::Passes;

  struct Form {
    std::string name;
    tests::ColumnFilter filter;
    Passes passes;
    irs::NullCheckKind null_check = irs::NullCheckKind::None;
  };

  static bool Holds(duckdb::ExpressionType cmp, const Value& v,
                    const Value& key) {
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

  static std::vector<Form> Forms(const Case& c, const Value& lo,
                                 const Value& hi, const Value& mid) {
    using enum duckdb::ExpressionType;
    const auto compare = [&](duckdb::ExpressionType cmp, const Value& key) {
      return Form{"", tests::Compared(cmp, key),
                  [cmp, key](const Value& v) { return Holds(cmp, v, key); }};
    };
    const auto rowwise = [&](Passes passes) {
      return Form{"", tests::Rowwise(passes), passes};
    };
    const auto null = [&](bool is_null) {
      return Form{"", tests::NullChecked(is_null),
                  [=](const Value& v) { return v.IsNull() == is_null; }};
    };
    const auto outside = [&] {
      return rowwise([lo, hi](const Value& v) {
        return Holds(COMPARE_NOTEQUAL, v, lo) && Holds(COMPARE_NOTEQUAL, v, hi);
      });
    };
    const auto both = [](Form a, Form b) {
      return Form{"", tests::Both(std::move(a.filter), std::move(b.filter)),
                  [a = std::move(a.passes), b = std::move(b.passes)](
                    const Value& v) { return a(v) && b(v); }};
    };
    const auto either = [](Form a, Form b) {
      return Form{"", tests::Either(std::move(a.filter), std::move(b.filter)),
                  [a = std::move(a.passes), b = std::move(b.passes)](
                    const Value& v) { return a(v) || b(v); }};
    };
    std::vector<Form> forms;
    const auto add = [&](std::string name, Form form,
                         irs::NullCheckKind check = irs::NullCheckKind::None) {
      form.name = std::move(name);
      form.null_check = check;
      forms.push_back(std::move(form));
    };
    for (const auto cmp : {COMPARE_EQUAL, COMPARE_NOTEQUAL, COMPARE_LESSTHAN,
                           COMPARE_LESSTHANOREQUALTO, COMPARE_GREATERTHAN,
                           COMPARE_GREATERTHANOREQUALTO}) {
      add(absl::StrCat(duckdb::ExpressionTypeToString(cmp), " a value"),
          compare(cmp, mid));
    }
    add("equals null", compare(COMPARE_EQUAL, Value{c.type}));
    add("distinct from a value", rowwise([lo](const Value& v) {
          return !Value::NotDistinctFrom(v, lo);
        }));
    add("is null", null(true));
    add("is null, checked on validity alone", null(true),
        irs::NullCheckKind::IsNull);
    add("is not null", null(false));
    add("is not null, checked on validity alone", null(false),
        irs::NullCheckKind::IsNotNull);
    add("inside a list", Form{"", tests::AnyOf(c.type, {lo, hi, mid}),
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

  void CheckFilterForms(const Case& c, const std::vector<Value>& rows,
                        irs::SegmentReader& r, const irs::ColumnReader& col) {
    auto lo = c.value(0);
    auto hi = lo;
    auto mid = lo;
    bool any = false;
    for (uint64_t g = 0; g < c.rows; g += 7) {
      const auto& v = rows[g];
      if (v.IsNull()) {
        continue;
      }
      if (!any || duckdb::ValueOperations::LessThan(v, lo)) {
        lo = v;
      }
      if (!any || duckdb::ValueOperations::GreaterThan(v, hi)) {
        hi = v;
      }
      if (!any || g <= c.rows / 2) {
        mid = v;
      }
      any = true;
    }
    for (const auto& form : Forms(c, lo, hi, mid)) {
      SCOPED_TRACE(form.name);
      std::vector<bool> expected(rows.size());
      for (size_t g = 0; g < rows.size(); ++g) {
        expected[g] = form.passes(rows[g]);
      }
      const auto filter_state = form.filter.State();
      bool agrees = true;
      for (const duckdb::idx_t strides :
           {duckdb::idx_t{1}, duckdb::idx_t{5}, duckdb::idx_t{0}}) {
        auto state = col.InitScan(r.Ctx());
        for (uint64_t anchor = 0; agrees && anchor < c.rows;
             anchor += STANDARD_VECTOR_SIZE) {
          const duckdb::idx_t stride = strides != 0 ? strides
                                       : anchor / STANDARD_VECTOR_SIZE % 4 != 3
                                         ? 5
                                         : 1;
          const auto span =
            std::min<uint64_t>(c.rows - anchor, STANDARD_VECTOR_SIZE);
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          duckdb::idx_t count = 0;
          for (duckdb::idx_t i = 0; i < span; i += stride) {
            sel.set_index(count++, i);
          }
          duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
          const auto kept =
            col.GatherFilter(state, anchor, span, sel, count, *filter_state,
                             form.null_check, out);
          duckdb::idx_t next = 0;
          for (duckdb::idx_t i = 0; agrees && i < span; i += stride) {
            const bool got = next < kept && sel.get_index(next) == i;
            next += got ? 1 : 0;
            agrees = got == expected[anchor + i];
            EXPECT_TRUE(agrees) << c.name << " row " << anchor + i << " value "
                                << rows[anchor + i].ToString() << " stride "
                                << stride << " kept " << got;
            if (agrees && got && form.null_check == irs::NullCheckKind::None) {
              agrees =
                Value::NotDistinctFrom(out.GetValue(i), rows[anchor + i]);
              EXPECT_TRUE(agrees)
                << c.name << " row " << anchor + i << " holds "
                << out.GetValue(i).ToString() << " for "
                << rows[anchor + i].ToString() << " stride " << stride;
            }
          }
          if (agrees) {
            agrees = next == kept;
            EXPECT_TRUE(agrees) << c.name << " kept " << kept << " rows";
          }
        }
      }
    }
  }

  void DescribeBlocks(irs::SegmentReader& r, const irs::ColumnReader& col) {
    irs::ReadContext ctx{r};
    irs::BlockWindow window{};
    uint64_t row = 0;
    for (const auto& block : col.DataBlocks()) {
      window = col.Locate(row, window);
      const auto segment = col.OpenSegment(window.block, ctx);
      if (segment->function.get_segment_info) {
        EXPECT_FALSE(segment->function.get_segment_info(*segment).empty())
          << duckdb::CompressionTypeToString(block.codec->type)
          << " block at row " << row;
      }
      row += block.tuple_count;
    }
  }

  void Check(const Case& c) {
    SCOPED_TRACE(c.name);
    const auto rows = ExpectedRows(c);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows));
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->RowCount(), c.rows);
    if (c.stored && c.codec != COMPRESSION_AUTO) {
      std::string codecs;
      bool found = false;
      for (const auto& block : col->DataBlocks()) {
        absl::StrAppend(
          &codecs, duckdb::CompressionTypeToString(block.codec->type), " ");
        found = found || block.codec->type == c.codec;
      }
      ASSERT_TRUE(found) << codecs;
    }
    ASSERT_NO_FATAL_FAILURE(CheckScans(c, rows, r, *col));
    ASSERT_NO_FATAL_FAILURE(CheckGathers(c, rows, r, *col));
    ASSERT_NO_FATAL_FAILURE(CheckSelections(c, rows, r, *col));
    ASSERT_NO_FATAL_FAILURE(CheckPoints(c, rows, r, *col));
    ASSERT_NO_FATAL_FAILURE(CheckFilterForms(c, rows, r, *col));
    DescribeBlocks(r, *col);
  }
};

TEST_F(ColCodecPathsTest, BitpackingReadsEveryIntegerTypeInEveryMode) {
  BitpackingCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, RleReadsRunsOfEveryType) {
  RleCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, WideIntegersReadThroughEveryPath) {
  WideIntegerCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, NumericCodecsReadEveryTypeThroughEveryPath) {
  NumericCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, RleReadsARunLongerThanARunCounter) {
  LongRunCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, UncompressedAndConstantBlocksOfEveryType) {
  UncompressedAndConstantCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, AlpCodecsReadFloatsAndDoubles) {
  AlpCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, RoaringReadsEveryContainerKind) {
  RoaringCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, AutoReadsEveryNumericTypeAndShape) {
  AutoCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, AutoReadsWideIntegers) {
  AutoWideIntegerCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, TextCodecsReadEveryShape) {
  TextCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, AllNullBlocksFillTheirPartOfAVector) {
  AllNullBlockCases([&](const Case& c) { Check(c); });
}

TEST_F(ColCodecPathsTest, FiltersSplitAVectorAtBlockBoundaries) {
  UnalignedBlockCases([&](const Case& c) { Check(c); });
}

}  // namespace
