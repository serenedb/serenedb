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
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/formats/column/codecs/codec_cases.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;

class CodecFilterTest : public TestBase {
 protected:
  using ExpressionPtr = std::unique_ptr<duckdb::Expression>;

  struct Form {
    std::string name;
    ExpressionPtr expr;
    irs::NullCheckKind null_check = irs::NullCheckKind::None;
  };

  static ExpressionPtr Ref(const Case& c) {
    return std::make_unique<duckdb::BoundReferenceExpression>(c.type, 0);
  }

  static ExpressionPtr Const(const Value& v) {
    return std::make_unique<duckdb::BoundConstantExpression>(v);
  }

  static ExpressionPtr Compare(const Case& c, duckdb::ExpressionType cmp,
                               const Value& v) {
    return duckdb::BoundComparisonExpression::Create(cmp, Ref(c), Const(v));
  }

  static ExpressionPtr Operator(duckdb::ExpressionType type, ExpressionPtr a,
                                ExpressionPtr b = nullptr,
                                ExpressionPtr d = nullptr) {
    auto op = std::make_unique<duckdb::BoundOperatorExpression>(
      type, LogicalType::BOOLEAN);
    op->GetChildrenMutable().push_back(std::move(a));
    if (b) {
      op->GetChildrenMutable().push_back(std::move(b));
    }
    if (d) {
      op->GetChildrenMutable().push_back(std::move(d));
    }
    return op;
  }

  static ExpressionPtr Join(duckdb::ExpressionType type, ExpressionPtr a,
                            ExpressionPtr b) {
    return std::make_unique<duckdb::BoundConjunctionExpression>(
      type, std::move(a), std::move(b));
  }

  static std::vector<Form> Forms(const Case& c, const Value& lo,
                                 const Value& hi, const Value& mid) {
    using enum duckdb::ExpressionType;
    const auto outside = [&] {
      return Operator(COMPARE_NOT_IN, Ref(c), Const(lo), Const(hi));
    };
    std::vector<Form> forms;
    for (const auto cmp : {COMPARE_EQUAL, COMPARE_NOTEQUAL, COMPARE_LESSTHAN,
                           COMPARE_LESSTHANOREQUALTO, COMPARE_GREATERTHAN,
                           COMPARE_GREATERTHANOREQUALTO}) {
      forms.emplace_back(
        absl::StrCat(duckdb::ExpressionTypeToString(cmp), " a value"),
        Compare(c, cmp, mid));
    }
    forms.emplace_back("equals null", Compare(c, COMPARE_EQUAL, Value{c.type}));
    forms.emplace_back("distinct from a value",
                       Compare(c, COMPARE_DISTINCT_FROM, lo));
    forms.emplace_back(
      "equals itself",
      duckdb::BoundComparisonExpression::Create(COMPARE_EQUAL, Ref(c), Ref(c)));
    forms.emplace_back("is null", Operator(OPERATOR_IS_NULL, Ref(c)));
    forms.emplace_back("is null, checked on validity alone",
                       Operator(OPERATOR_IS_NULL, Ref(c)),
                       irs::NullCheckKind::IsNull);
    forms.emplace_back("is not null", Operator(OPERATOR_IS_NOT_NULL, Ref(c)));
    forms.emplace_back("is not null, checked on validity alone",
                       Operator(OPERATOR_IS_NOT_NULL, Ref(c)),
                       irs::NullCheckKind::IsNotNull);
    forms.emplace_back(
      "a comparison is null",
      Operator(OPERATOR_IS_NULL, Compare(c, COMPARE_EQUAL, lo)));
    forms.emplace_back("outside a list", outside());
    forms.emplace_back("not in a null",
                       Operator(OPERATOR_NOT, Operator(COMPARE_IN, Ref(c),
                                                       Const(Value{c.type}))));
    forms.emplace_back("between two values",
                       duckdb::BoundBetweenExpression::Create(
                         Ref(c), Const(lo), Const(hi), true, false));
    forms.emplace_back(
      "a case", std::make_unique<duckdb::BoundCaseExpression>(
                  Compare(c, COMPARE_EQUAL, lo), Const(Value::BOOLEAN(false)),
                  Const(Value::BOOLEAN(true))));
    forms.emplace_back(
      "a range",
      Join(CONJUNCTION_AND, Compare(c, COMPARE_GREATERTHANOREQUALTO, lo),
           Compare(c, COMPARE_LESSTHAN, hi)));
    forms.emplace_back("either value",
                       Join(CONJUNCTION_OR, Compare(c, COMPARE_EQUAL, lo),
                            Compare(c, COMPARE_EQUAL, hi)));
    forms.emplace_back(
      "a value or outside a list",
      Join(CONJUNCTION_OR, Compare(c, COMPARE_EQUAL, lo), outside()));
    forms.emplace_back(
      "outside a list and not a value",
      Join(CONJUNCTION_AND, outside(), Compare(c, COMPARE_NOTEQUAL, lo)));
    forms.emplace_back("null or a value",
                       Join(CONJUNCTION_OR, Operator(OPERATOR_IS_NULL, Ref(c)),
                            Compare(c, COMPARE_EQUAL, lo)));
    forms.emplace_back(
      "not null and not a value",
      Join(CONJUNCTION_AND, Operator(OPERATOR_IS_NOT_NULL, Ref(c)),
           Compare(c, COMPARE_NOTEQUAL, lo)));
    return forms;
  }

  static std::vector<bool> Evaluate(duckdb::ClientContext& context,
                                    const Case& c,
                                    const duckdb::Expression& expr,
                                    const std::vector<Value>& rows) {
    std::vector<bool> out(rows.size());
    duckdb::ExpressionExecutor executor{context, expr};
    duckdb::DataChunk chunk;
    const LogicalType types[] = {c.type};
    chunk.Initialize(duckdb::Allocator::Get(context), types);
    for (uint64_t pos = 0; pos < rows.size(); pos += STANDARD_VECTOR_SIZE) {
      const auto take =
        std::min<uint64_t>(rows.size() - pos, STANDARD_VECTOR_SIZE);
      chunk.Reset();
      chunk.SetChildCardinality(take);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        chunk.data[0].SetValue(k, rows[pos + k]);
      }
      duckdb::Vector verdicts{LogicalType::BOOLEAN, STANDARD_VECTOR_SIZE};
      executor.ExecuteExpression(chunk, verdicts);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto verdict = verdicts.GetValue(k);
        out[pos + k] = !verdict.IsNull() && verdict.GetValue<bool>();
      }
    }
    return out;
  }

  void CheckFilterForms(const Case& c, const std::vector<Value>& rows,
                        irs::SegmentReader& r, const irs::ColumnReader& col) {
    duckdb::Connection con;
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
      const auto expected = Evaluate(*con.context, c, *form.expr, rows);
      const duckdb::ExpressionFilter filter{form.expr->Copy()};
      auto filter_state =
        duckdb::ExpressionFilterState::Initialize(*con.context, filter);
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

  void Check(const Case& c) {
    SCOPED_TRACE(c.name);
    const auto rows = ExpectedRows(c);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, rows));
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_NO_FATAL_FAILURE(CheckFilterForms(c, rows, r, *col));
  }
};

TEST_F(CodecFilterTest, BitpackingAnswersEveryForm) {
  BitpackingCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, RleAnswersEveryForm) {
  RleCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, WideIntegersAnswerEveryForm) {
  WideIntegerCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, NumericCodecsAnswerEveryForm) {
  NumericCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, LongRunsAnswerEveryForm) {
  LongRunCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, UncompressedAndConstantBlocksAnswerEveryForm) {
  UncompressedAndConstantCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, AlpCodecsAnswerEveryForm) {
  AlpCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, RoaringAnswersEveryForm) {
  RoaringCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, AutoAnswersEveryForm) {
  AutoCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, AutoAnswersEveryFormOnWideIntegers) {
  AutoWideIntegerCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, TextCodecsAnswerEveryForm) {
  TextCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, AllNullBlocksAnswerEveryForm) {
  AllNullBlockCases([&](const Case& c) { Check(c); });
}

TEST_F(CodecFilterTest, UnalignedBlocksAnswerEveryForm) {
  UnalignedBlockCases([&](const Case& c) { Check(c); });
}

}  // namespace
