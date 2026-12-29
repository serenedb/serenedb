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

#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/writer.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr uint64_t kWindow = STANDARD_VECTOR_SIZE;
constexpr uint64_t kWindows = 64;
constexpr uint64_t kLook = 20;

struct Below {
  irs::field_id field;
  int64_t bound;
  std::unique_ptr<duckdb::TableFilter> filter =
    duckdb::ExpressionFilter::CreateComparisonFilter(
      duckdb::ExpressionType::COMPARE_LESSTHAN, duckdb::Value::BIGINT(bound));

  char Name() const { return static_cast<char>('a' + field); }
};

class Recorder final : public duckdb::FilterExecutor {
 public:
  Recorder(duckdb::FilterExecutor& filter, char name, std::string& calls)
    : _filter{filter}, _name{name}, _calls{calls} {}

  duckdb::idx_t FilterSelection(duckdb::SelectionVector& sel,
                                duckdb::Vector& vector,
                                duckdb::idx_t scan_count,
                                duckdb::idx_t& approved_tuple_count) final {
    _calls += _name;
    return _filter.FilterSelection(sel, vector, scan_count,
                                   approved_tuple_count);
  }

 private:
  duckdb::FilterExecutor& _filter;
  char _name;
  std::string& _calls;
};

class FilterOrderTest : public TestBase {
 protected:
  class Thread {
   public:
    explicit Thread(const FilterOrderTest& test) : _test{test} {}
    Thread(const FilterOrderTest& test, irs::LearnedFilterOrder& order,
           bool learns)
      : _test{test} {
      _states.ShareOrder(order, learns);
    }

    void Bind(std::vector<const Below*> filters) {
      std::vector<irs::ColFilterSpec> specs;
      for (const auto* below : filters) {
        auto& state = _states.State(*_connection.context, *below->filter);
        if (!dynamic_cast<Recorder*>(state.executor)) {
          state.executor = _recorders
                             .emplace_back(std::make_unique<Recorder>(
                               *state.executor, below->Name(), _calls))
                             .get();
        }
        specs.push_back({.field = below->field, .filter = below->filter.get()});
      }
      _chain.Clear();
      _chain.Bind(_test._written->View(), _context, specs, *_connection.context,
                  _states);
      _chain.FinishBind();
      _row = 0;
    }

    std::string Window() {
      _calls.clear();
      duckdb::SelectionVector sel{kWindow};
      std::iota(sel.data(), sel.data() + kWindow, duckdb::sel_t{0});
      _chain.FilterWindow(_row, kWindow, sel, kWindow, nullptr);
      _row += kWindow;
      return _calls;
    }

    void Run(uint64_t windows) {
      for (uint64_t w = 0; w < windows; ++w) {
        Window();
      }
    }

   private:
    const FilterOrderTest& _test;
    duckdb::Connection _connection;
    irs::ReadContext _context{_test._written->segment->Reader()};
    std::string _calls;
    std::vector<std::unique_ptr<Recorder>> _recorders;
    irs::ColFilterStateCache _states;
    irs::ColFilterChain _chain;
    uint64_t _row = 0;
  };

  void SetUp() final {
    TestBase::SetUp();
    irs::ColWriter writer{_dir.Tracker("seg"), irs::WriteTier::Merge};
    const auto fill = [&](irs::field_id field, uint64_t step) {
      auto& column = writer.OpenColumn(field, duckdb::LogicalType::BIGINT, {});
      for (uint64_t row = 0; row < kWindows * kWindow; row += kWindow) {
        duckdb::Vector values{duckdb::LogicalType::BIGINT, kWindow};
        auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
        for (uint64_t k = 0; k < kWindow; ++k) {
          data[k] = static_cast<int64_t>((row + k) * step % 100);
        }
        duckdb::FlatVector::SetSize(values, kWindow);
        column.Append(values, kWindow);
      }
    };
    fill(nine_of_ten.field, 1);
    fill(one_of_ten.field, 7);
    fill(nearly_all.field, 13);
    writer.Commit(0);
    _dir.Seal("seg", *writer.TakeReader());
    _written.emplace(tests::MakeSegment(
      1, kWindows * kWindow, kWindows * kWindow, 0,
      std::make_unique<irs::SegmentReader>(
        irs::format_utils::OpenInput(_dir.Fs(), _dir.Root(),
                                     irs::FileName("seg", irs::kColFile),
                                     _dir.Written("seg").Size(irs::kColFile),
                                     {}, duckdb::MappedFileAccess::RANDOM),
        _dir.ReadMeta("seg"))));
  }

  const Below nine_of_ten{.field = 1, .bound = 90};
  const Below one_of_ten{.field = 2, .bound = 10};
  const Below nearly_all{.field = 3, .bound = 99};

  tests::IndexDir _dir{TestEnv::MemoryRoot()};
  std::optional<irs::WrittenSegment> _written;
};

TEST_F(FilterOrderTest, ALearnedOrderStaysWithItsFilters) {
  Thread thread{*this};
  thread.Bind({&nine_of_ten, &one_of_ten});
  EXPECT_EQ("bc", thread.Window());
  thread.Run(kLook);
  EXPECT_EQ("cb", thread.Window());
  thread.Bind({&nine_of_ten, &one_of_ten});
  EXPECT_EQ("cb", thread.Window());
  thread.Bind({&nine_of_ten, &nearly_all});
  EXPECT_EQ("bd", thread.Window());
}

TEST_F(FilterOrderTest, ALookGoesOnInTheNextSegment) {
  Thread thread{*this};
  thread.Bind({&nine_of_ten, &one_of_ten});
  thread.Run(kLook / 2);
  thread.Bind({&nine_of_ten, &one_of_ten});
  thread.Run(kLook / 2 - 1);
  EXPECT_EQ("bc", thread.Window());
  EXPECT_EQ("cb", thread.Window());
}

TEST_F(FilterOrderTest, AllThreadsUseWhatTheFirstOneLearned) {
  irs::LearnedFilterOrder order;
  Thread first{*this, order, true};
  Thread second{*this, order, false};
  first.Bind({&nine_of_ten, &one_of_ten});
  second.Bind({&nine_of_ten, &one_of_ten});
  second.Run(2 * kLook);
  EXPECT_EQ("bc", second.Window());
  first.Run(kLook);
  EXPECT_EQ("cb", second.Window());
  second.Bind({&nine_of_ten, &nearly_all, &one_of_ten});
  EXPECT_EQ("cdb", second.Window());
  first.Bind({&nearly_all, &nine_of_ten, &one_of_ten});
  EXPECT_EQ("dcb", first.Window());
}

}  // namespace
