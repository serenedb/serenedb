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
#include <gtest/gtest.h>

#include <atomic>
#include <cmath>
#include <limits>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/presorted_merge.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/server/test_functions.hpp"

namespace {

using duckdb::idx_t;
using Row = std::vector<duckdb::Value>;
using Position = std::pair<idx_t, idx_t>;

class ValuesInput final : public irs::PresortedMergeInput {
 public:
  explicit ValuesInput(std::vector<Row> rows) : _rows{std::move(rows)} {}

  idx_t Count() const override { return _rows.size(); }

  std::unique_ptr<irs::PresortedMergeReader> CreateReader() const override {
    return std::make_unique<Reader>(*this);
  }

  idx_t RowsRead() const noexcept { return _rows_read.load(); }

 private:
  class Reader final : public irs::PresortedMergeReader {
   public:
    explicit Reader(const ValuesInput& input) : _input{input} {}

    void Read(idx_t begin, idx_t count, duckdb::DataChunk& keys) override {
      for (idx_t c = 0; c != keys.ColumnCount(); ++c) {
        for (idx_t i = 0; i != count; ++i) {
          keys.data[c].SetValue(i, _input._rows[begin + i][c]);
        }
        duckdb::FlatVector::SetSize(keys.data[c], count);
      }
      keys.SetCardinalityUnsafe(count);
      _input._rows_read += count;
    }

   private:
    const ValuesInput& _input;
  };

  std::vector<Row> _rows;
  mutable std::atomic<idx_t> _rows_read{0};
};

class FailingInput final : public irs::PresortedMergeInput {
 public:
  idx_t Count() const override { return 5000; }

  std::unique_ptr<irs::PresortedMergeReader> CreateReader() const override {
    return std::make_unique<Reader>();
  }

 private:
  class Reader final : public irs::PresortedMergeReader {
   public:
    void Read(idx_t, idx_t, duckdb::DataChunk&) override {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("unreadable input"));
    }
  };
};

class TurnsInput final : public irs::PresortedMergeInput {
 public:
  TurnsInput(idx_t input, idx_t inputs, idx_t rows)
    : _input{input}, _inputs{inputs}, _rows{rows} {}

  idx_t Count() const override { return _rows; }

  std::unique_ptr<irs::PresortedMergeReader> CreateReader() const override {
    return std::make_unique<Reader>(*this);
  }

 private:
  class Reader final : public irs::PresortedMergeReader {
   public:
    explicit Reader(const TurnsInput& input) : _input{input} {}

    void Read(idx_t begin, idx_t count, duckdb::DataChunk& keys) override {
      auto* const values =
        duckdb::FlatVector::GetDataMutable<int64_t>(keys.data[0]);
      for (idx_t i = 0; i != count; ++i) {
        values[i] =
          static_cast<int64_t>((begin + i) * _input._inputs + _input._input);
      }
      duckdb::FlatVector::SetSize(keys.data[0], count);
      keys.SetCardinalityUnsafe(count);
    }

   private:
    const TurnsInput& _input;
  };

  idx_t _input;
  idx_t _inputs;
  idx_t _rows;
};

void Partition(irs::PresortedMerge& merge, idx_t inputs, idx_t max_partitions) {
  auto state = merge.BeginPartition(max_partitions);
  for (idx_t i = 0; i != inputs; ++i) {
    merge.Sample(state, i);
  }
  merge.Split(state);
  for (idx_t i = 0; i != inputs; ++i) {
    merge.Locate(state, i);
  }
  merge.EndPartition(state);
}

struct Key {
  duckdb::LogicalType type;
  duckdb::OrderType order = duckdb::OrderType::ASCENDING;
  duckdb::OrderByNullType nulls = duckdb::OrderByNullType::NULLS_LAST;
};

struct Loaded {
  std::vector<Key> keys;
  std::vector<std::vector<Row>> inputs;
};

Loaded gLoaded;

struct RowsInState final : duckdb::GlobalTableFunctionState {
  idx_t input = 0;
  idx_t row = 0;
};

std::unique_ptr<duckdb::FunctionData> RowsInBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  for (size_t k = 0; k != gLoaded.keys.size(); ++k) {
    return_types.push_back(gLoaded.keys[k].type);
    names.emplace_back(absl::StrCat("k", k));
  }
  return_types.push_back(duckdb::LogicalType::UBIGINT);
  names.emplace_back("input");
  return_types.push_back(duckdb::LogicalType::UBIGINT);
  names.emplace_back("seq");
  return nullptr;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> RowsInInit(
  duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
  return std::make_unique<RowsInState>();
}

void RowsInScan(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<RowsInState>(*input.global_state);
  const auto keys = gLoaded.keys.size();
  idx_t count = 0;
  while (count != STANDARD_VECTOR_SIZE &&
         state.input != gLoaded.inputs.size()) {
    const auto& rows = gLoaded.inputs[state.input];
    if (state.row == rows.size()) {
      ++state.input;
      state.row = 0;
      continue;
    }
    for (idx_t k = 0; k != keys; ++k) {
      output.data[k].SetValue(count, rows[state.row][k]);
    }
    output.data[keys].SetValue(count, duckdb::Value::UBIGINT(state.input));
    output.data[keys + 1].SetValue(count, duckdb::Value::UBIGINT(state.row));
    ++state.row;
    ++count;
  }
  output.SetCardinalityUnsafe(count);
}

void RegisterRowsIn(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(
    duckdb::TableFunction("rows_in", {}, RowsInScan, RowsInBind, RowsInInit));
}

SDB_TEST_FUNCTIONS kRowsIn{"rows in", &RegisterRowsIn};

class PresortedMergeTest : public ::testing::Test {
 protected:
  std::string Ordering(const std::vector<Key>& keys) const {
    std::string sql;
    for (size_t k = 0; k != keys.size(); ++k) {
      absl::StrAppend(
        &sql, sql.empty() ? "" : ", ", "k", k,
        keys[k].order == duckdb::OrderType::DESCENDING ? " DESC" : " ASC",
        keys[k].nulls == duckdb::OrderByNullType::NULLS_FIRST ? " NULLS FIRST"
                                                              : " NULLS LAST");
    }
    return sql;
  }

  void Load(const std::vector<Key>& keys,
            const std::vector<std::vector<Row>>& inputs) {
    gLoaded = {keys, inputs};
  }

  std::vector<std::vector<Row>> SortEach(
    const std::vector<Key>& keys, const std::vector<std::vector<Row>>& inputs) {
    Load(keys, inputs);
    std::vector<std::vector<Row>> sorted(inputs.size());
    const auto result = _con.Query(absl::StrCat(
      "SELECT * FROM rows_in() ORDER BY input, ", Ordering(keys), ", seq"));
    EXPECT_FALSE(result->HasError()) << result->GetError();
    const auto rows = result->Collection().GetRows();
    for (idx_t r = 0; r != rows.size(); ++r) {
      Row row;
      for (idx_t k = 0; k != keys.size(); ++k) {
        row.push_back(rows.GetValue(k, r));
      }
      sorted[rows.GetValue(keys.size(), r).GetValue<uint64_t>()].push_back(
        std::move(row));
    }
    return sorted;
  }

  std::vector<Position> Expected(const std::vector<Key>& keys,
                                 const std::vector<std::vector<Row>>& inputs) {
    Load(keys, inputs);
    const auto result =
      _con.Query(absl::StrCat("SELECT input, seq FROM rows_in() ORDER BY ",
                              Ordering(keys), ", input, seq"));
    EXPECT_FALSE(result->HasError()) << result->GetError();
    std::vector<Position> out;
    const auto rows = result->Collection().GetRows();
    for (idx_t r = 0; r != rows.size(); ++r) {
      out.emplace_back(rows.GetValue(0, r).GetValue<uint64_t>(),
                       rows.GetValue(1, r).GetValue<uint64_t>());
    }
    return out;
  }

  static std::shared_ptr<irs::PresortedMerge> MakeMerge(
    const std::vector<Key>& keys, const std::vector<std::vector<Row>>& inputs,
    std::vector<std::shared_ptr<ValuesInput>>* out = nullptr) {
    std::vector<duckdb::LogicalType> types;
    std::vector<duckdb::OrderModifiers> modifiers;
    for (const auto& key : keys) {
      types.push_back(key.type);
      modifiers.emplace_back(key.order, key.nulls);
    }
    std::vector<std::shared_ptr<irs::PresortedMergeInput>> sources;
    for (const auto& rows : inputs) {
      auto input = std::make_shared<ValuesInput>(rows);
      if (out != nullptr) {
        out->push_back(input);
      }
      sources.push_back(std::move(input));
    }
    return std::make_shared<irs::PresortedMerge>(
      std::move(types), std::move(modifiers), std::move(sources));
  }

  static std::vector<Position> Expand(
    const std::vector<irs::PresortedRun>& runs) {
    std::vector<Position> out;
    for (const auto& run : runs) {
      for (idx_t r = 0; r != run.count; ++r) {
        out.emplace_back(run.input, run.begin + r);
      }
    }
    return out;
  }

  static std::vector<irs::PresortedRun> MergeAll(
    const irs::PresortedMerge& merge) {
    std::vector<irs::PresortedRun> runs;
    for (idx_t p = 0; p != merge.PartitionCount(); ++p) {
      std::vector<irs::PresortedRun> part;
      auto state = merge.BeginMerge(p);
      state.Merge(part, std::numeric_limits<idx_t>::max());
      runs.insert(runs.end(), part.begin(), part.end());
    }
    return runs;
  }

  void Check(const std::vector<Key>& keys, std::vector<std::vector<Row>> inputs,
             idx_t partitions) {
    inputs = SortEach(keys, inputs);
    const auto merge = MakeMerge(keys, inputs);
    Partition(*merge, inputs.size(), partitions);
    EXPECT_LE(merge->PartitionCount(), std::max<idx_t>(partitions, 1));
    EXPECT_EQ(Expected(keys, inputs), Expand(MergeAll(*merge)));
  }

  duckdb::Connection _con;
};

duckdb::Value RandomValue(const duckdb::LogicalType& type, std::mt19937_64& rng,
                          int64_t range) {
  std::uniform_int_distribution<int64_t> dist{0, range - 1};
  if (rng() % 10 == 0) {
    return duckdb::Value{type};
  }
  const auto v = dist(rng);
  switch (type.id()) {
    case duckdb::LogicalTypeId::BIGINT:
      return duckdb::Value::BIGINT(v - range / 2);
    case duckdb::LogicalTypeId::TIMESTAMP:
      return duckdb::Value::TIMESTAMP(duckdb::timestamp_t{v * 1000});
    case duckdb::LogicalTypeId::DOUBLE: {
      static constexpr double kSpecial[] = {
        std::numeric_limits<double>::quiet_NaN(), -0.0, 0.0,
        std::numeric_limits<double>::infinity(),
        -std::numeric_limits<double>::infinity()};
      if (v % 7 == 0) {
        return duckdb::Value::DOUBLE(kSpecial[v % 5]);
      }
      return duckdb::Value::DOUBLE(static_cast<double>(v - range / 2) / 3.0);
    }
    case duckdb::LogicalTypeId::VARCHAR:
      return duckdb::Value{
        absl::StrCat(v % 3 == 0 ? "a-shared-long-prefix-" : "", v % 97, "-",
                     std::string(static_cast<size_t>(v % 5), 'z'))};
    case duckdb::LogicalTypeId::LIST: {
      std::vector<duckdb::Value> items;
      for (int64_t i = 0; i != v % 4; ++i) {
        items.push_back(
          duckdb::Value::INTEGER(static_cast<int32_t>((v >> i) % 5)));
      }
      return duckdb::Value::LIST(duckdb::LogicalType::INTEGER, items);
    }
    default:
      return duckdb::Value{type};
  }
}

std::vector<std::vector<Row>> RandomInputs(const std::vector<Key>& keys,
                                           size_t inputs, size_t rows,
                                           int64_t range, uint64_t seed) {
  std::mt19937_64 rng{seed};
  std::vector<std::vector<Row>> out(inputs);
  for (auto& input : out) {
    const auto count = rows == 0 ? 0 : rng() % (2 * rows);
    for (size_t r = 0; r != count; ++r) {
      Row row;
      for (const auto& key : keys) {
        row.push_back(RandomValue(key.type, rng, range));
      }
      input.push_back(std::move(row));
    }
  }
  return out;
}

TEST_F(PresortedMergeTest, RowsOfAnInputWithEqualLongKeysStayInOrder) {
  constexpr size_t kInputs = 12;
  constexpr size_t kLongest = 300;
  std::mt19937_64 rng{51};
  const std::vector<Key> keys{{duckdb::LogicalType::VARCHAR}};
  std::vector<std::vector<Row>> inputs(kInputs);
  for (auto& rows : inputs) {
    for (size_t length = 1; length != kLongest; ++length) {
      rows.resize(rows.size() + 2 + rng() % 6,
                  {duckdb::Value{std::string(length, 'a')}});
    }
  }
  for (const idx_t partitions : {1, 4}) {
    const auto merge = MakeMerge(keys, inputs);
    Partition(*merge, kInputs, partitions);
    std::vector<idx_t> next(kInputs);
    size_t longest = 0;
    for (const auto& [input, row] : Expand(MergeAll(*merge))) {
      ASSERT_EQ(next[input]++, row) << input;
      const auto length =
        duckdb::StringValue::Get(inputs[input][row][0]).size();
      ASSERT_LE(longest, length);
      longest = length;
    }
    for (size_t input = 0; input != kInputs; ++input) {
      EXPECT_EQ(inputs[input].size(), next[input]);
    }
  }
}

TEST_F(PresortedMergeTest, EveryKeyTypeAndModifierMatchesOrderBy) {
  const duckdb::LogicalType types[] = {
    duckdb::LogicalType::BIGINT, duckdb::LogicalType::TIMESTAMP,
    duckdb::LogicalType::DOUBLE, duckdb::LogicalType::VARCHAR,
    duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER)};
  uint64_t seed = 1;
  for (const auto& type : types) {
    for (const auto order :
         {duckdb::OrderType::ASCENDING, duckdb::OrderType::DESCENDING}) {
      for (const auto nulls : {duckdb::OrderByNullType::NULLS_FIRST,
                               duckdb::OrderByNullType::NULLS_LAST}) {
        SCOPED_TRACE(absl::StrCat(type.ToString(), " ", seed));
        const std::vector<Key> keys{{type, order, nulls}};
        Check(keys, RandomInputs(keys, 5, 300, 200, seed++), 1);
      }
    }
  }
}

TEST_F(PresortedMergeTest, CompositeKeysMatchOrderBy) {
  const std::vector<Key> keys{
    {duckdb::LogicalType::VARCHAR},
    {duckdb::LogicalType::TIMESTAMP, duckdb::OrderType::DESCENDING,
     duckdb::OrderByNullType::NULLS_FIRST}};
  for (uint64_t seed = 0; seed != 6; ++seed) {
    SCOPED_TRACE(seed);
    Check(keys, RandomInputs(keys, 1 + seed * 3, 400, 50, seed), 1 + seed);
  }
}

TEST_F(PresortedMergeTest, RandomKeysOfManyRowsMatchOrderBy) {
  const std::vector<Key> number{{duckdb::LogicalType::BIGINT}};
  const std::vector<Key> text_and_number{
    {duckdb::LogicalType::VARCHAR},
    {duckdb::LogicalType::BIGINT, duckdb::OrderType::DESCENDING}};
  uint64_t seed = 31;
  for (const auto* const keys : {&number, &text_and_number}) {
    for (const idx_t partitions : {1, 2}) {
      SCOPED_TRACE(seed);
      Check(*keys, RandomInputs(*keys, 6, 10000, 1 << 20, seed++), partitions);
    }
  }
}

TEST_F(PresortedMergeTest, PartitionsSplitGroupsOfEqualKeys) {
  const std::vector<Key> keys{{duckdb::LogicalType::BIGINT}};
  std::vector<std::vector<Row>> inputs(4);
  for (size_t i = 0; i != inputs.size(); ++i) {
    for (int64_t r = 0; r != 20000; ++r) {
      inputs[i].push_back({duckdb::Value::BIGINT(r / 1000)});
    }
  }
  for (const idx_t partitions : {1, 2, 3, 8, 16}) {
    SCOPED_TRACE(partitions);
    Check(keys, inputs, partitions);
  }
}

TEST_F(PresortedMergeTest, LongRunsAreNotReadRowByRow) {
  const std::vector<Key> keys{{duckdb::LogicalType::BIGINT}};
  std::vector<std::vector<Row>> inputs(2);
  for (int64_t r = 0; r != 100000; ++r) {
    inputs[r < 50000 ? 0 : 1].push_back({duckdb::Value::BIGINT(r)});
  }
  for (int64_t r = 0; r != 3; ++r) {
    inputs[0].push_back({duckdb::Value::BIGINT(100000 + 2 * r)});
    inputs[1].push_back({duckdb::Value::BIGINT(100001 + 2 * r)});
  }
  std::vector<std::shared_ptr<ValuesInput>> sources;
  const auto merge = MakeMerge(keys, inputs, &sources);
  Partition(*merge, inputs.size(), 1);
  const auto runs = MergeAll(*merge);
  EXPECT_EQ(Expected(keys, inputs), Expand(runs));
  EXPECT_GE(9, runs.size());
  EXPECT_GT(20000, sources[0]->RowsRead() + sources[1]->RowsRead());
}

TEST_F(PresortedMergeTest, RunEndingEarlyInItsProbedRangeStopsAtTheRival) {
  const std::vector<Key> keys{{duckdb::LogicalType::BIGINT}};
  std::vector<std::vector<Row>> inputs(2);
  for (int64_t r = 0; r != 10000; ++r) {
    inputs[0].push_back({duckdb::Value::BIGINT(r)});
  }
  inputs[1].push_back({duckdb::Value::BIGINT(5000)});
  const auto merge = MakeMerge(keys, inputs);
  Partition(*merge, inputs.size(), 1);
  const auto runs = MergeAll(*merge);
  EXPECT_EQ(Expected(keys, inputs), Expand(runs));
  EXPECT_EQ(3, runs.size());
}

TEST_F(PresortedMergeTest, StretchesLongerThanARead) {
  constexpr size_t kInputs = 3;
  constexpr int64_t kRows = 60'000;
  const std::vector<Key> keys{{duckdb::LogicalType::BIGINT}};
  for (const int64_t stretch : {1500, 5000, 9000}) {
    SCOPED_TRACE(stretch);
    std::vector<std::vector<Row>> inputs(kInputs);
    for (int64_t r = 0; r != kRows; ++r) {
      inputs[r / stretch % kInputs].push_back({duckdb::Value::BIGINT(r / 3)});
    }
    std::vector<std::shared_ptr<ValuesInput>> sources;
    const auto merge = MakeMerge(keys, inputs, &sources);
    Partition(*merge, inputs.size(), 1);
    EXPECT_EQ(Expected(keys, inputs), Expand(MergeAll(*merge)));
    size_t read = 0;
    for (const auto& source : sources) {
      read += source->RowsRead();
    }
    EXPECT_GE(2 * kRows, read);
  }
}

TEST_F(PresortedMergeTest, MorePartitionsThanAChunkOfSamples) {
  const std::vector<Key> keys{{duckdb::LogicalType::BIGINT}};
  Check(keys, RandomInputs(keys, 2, 9000, 1 << 20, 47), 700);
}

TEST_F(PresortedMergeTest, ManyAndEmptyInputs) {
  const std::vector<Key> keys{{duckdb::LogicalType::BIGINT}};
  Check(keys, RandomInputs(keys, 64, 50, 1000, 7), 4);
  Check(keys, RandomInputs(keys, 256, 4, 1000, 8), 2);
  Check(keys, RandomInputs(keys, 3, 0, 10, 9), 4);
  std::vector<std::vector<Row>> one{{{duckdb::Value::BIGINT(1)}}, {}};
  Check(keys, one, 4);
}

TEST_F(PresortedMergeTest, ManyRowsThatTakeTurns) {
  constexpr idx_t kInputs = 3;
  constexpr idx_t kRows = 400'000;
  std::vector<std::shared_ptr<irs::PresortedMergeInput>> sources;
  for (idx_t input = 0; input != kInputs; ++input) {
    sources.push_back(std::make_shared<TurnsInput>(input, kInputs, kRows));
  }
  irs::PresortedMerge merge{
    {duckdb::LogicalType::BIGINT},
    {duckdb::OrderModifiers{duckdb::OrderType::ASCENDING,
                            duckdb::OrderByNullType::NULLS_LAST}},
    std::move(sources)};
  Partition(merge, kInputs, 1);
  const auto runs = MergeAll(merge);
  ASSERT_EQ(kInputs * kRows, runs.size());
  for (idx_t turn = 0; turn != runs.size(); ++turn) {
    ASSERT_EQ(turn % kInputs, runs[turn].input) << turn;
    ASSERT_EQ(turn / kInputs, runs[turn].begin) << turn;
    ASSERT_EQ(1, runs[turn].count) << turn;
  }
}

TEST_F(PresortedMergeTest, MergingInStepsGivesTheSameOrder) {
  const std::vector<Key> keys{{duckdb::LogicalType::VARCHAR},
                              {duckdb::LogicalType::BIGINT}};
  std::vector<std::vector<Row>> blocks(3);
  for (int64_t row = 0; row != 12000; ++row) {
    blocks[row / 1000 % 3].push_back(
      {duckdb::Value{"same"}, duckdb::Value::BIGINT(row)});
  }
  for (const auto& inputs :
       {SortEach(keys, RandomInputs(keys, 5, 1500, 30, 21)), blocks}) {
    SCOPED_TRACE(inputs.size());
    const auto merge = MakeMerge(keys, inputs);
    Partition(*merge, inputs.size(), 3);
    ASSERT_LT(1, merge->PartitionCount());
    const auto expected = Expected(keys, inputs);
    for (const idx_t step : {idx_t{1}, idx_t{3}, idx_t{2048}}) {
      SCOPED_TRACE(step);
      std::vector<irs::PresortedRun> runs;
      for (idx_t p = 0; p != merge->PartitionCount(); ++p) {
        auto state = merge->BeginMerge(p);
        while (!state.Done()) {
          std::vector<irs::PresortedRun> chunk;
          state.Merge(chunk, step);
          ASSERT_LE(chunk.size(), step);
          runs.insert(runs.end(), chunk.begin(), chunk.end());
        }
        std::vector<irs::PresortedRun> none;
        state.Merge(none, step);
        EXPECT_TRUE(none.empty());
      }
      EXPECT_EQ(expected, Expand(runs));
    }
  }
}

TEST_F(PresortedMergeTest, PartitionStepsInAnyOrderCutLikePartition) {
  const std::vector<Key> keys{{duckdb::LogicalType::VARCHAR},
                              {duckdb::LogicalType::BIGINT}};
  for (uint64_t seed = 0; seed != 6; ++seed) {
    const auto inputs =
      SortEach(keys, RandomInputs(keys, 3 + seed * 7, 600, 20, seed));
    const auto expected = Expected(keys, inputs);
    std::vector<idx_t> order(inputs.size());
    absl::c_iota(order, idx_t{0});
    std::mt19937_64 gen{seed};
    SCOPED_TRACE(seed);
    const auto serial = MakeMerge(keys, inputs);
    Partition(*serial, inputs.size(), 16);
    const auto stepped = MakeMerge(keys, inputs);
    auto state = stepped->BeginPartition(16);
    absl::c_shuffle(order, gen);
    for (const auto i : order) {
      stepped->Sample(state, i);
    }
    stepped->Split(state);
    absl::c_shuffle(order, gen);
    for (const auto i : order) {
      stepped->Locate(state, i);
    }
    stepped->EndPartition(state);
    ASSERT_EQ(serial->PartitionCount(), stepped->PartitionCount());
    ASSERT_LT(1, stepped->PartitionCount());
    std::vector<idx_t> taken(inputs.size());
    size_t at = 0;
    for (idx_t p = 0; p <= stepped->PartitionCount(); ++p) {
      idx_t cut = 0;
      for (idx_t i = 0; i != inputs.size(); ++i) {
        EXPECT_EQ(serial->PartitionBegin(p, i), stepped->PartitionBegin(p, i));
        cut += stepped->PartitionBegin(p, i);
      }
      ASSERT_LE(at, cut);
      for (; at != cut; ++at) {
        ++taken[expected[at].first];
      }
      for (idx_t i = 0; i != inputs.size(); ++i) {
        EXPECT_EQ(taken[i], stepped->PartitionBegin(p, i));
      }
    }
    EXPECT_EQ(expected, Expand(MergeAll(*stepped)));
  }
}

TEST_F(PresortedMergeTest, FailedReadStopsPartition) {
  const std::vector<Key> keys{{duckdb::LogicalType::BIGINT}};
  const auto inputs = SortEach(keys, RandomInputs(keys, 12, 300, 100, 5));
  std::vector<std::shared_ptr<irs::PresortedMergeInput>> sources;
  for (const auto& rows : inputs) {
    sources.push_back(std::make_shared<ValuesInput>(rows));
  }
  sources.insert(sources.begin() + 5, std::make_shared<FailingInput>());
  irs::PresortedMerge merge{
    {duckdb::LogicalType::BIGINT},
    {duckdb::OrderModifiers{duckdb::OrderType::ASCENDING,
                            duckdb::OrderByNullType::NULLS_LAST}},
    std::move(sources)};
  try {
    Partition(merge, inputs.size() + 1, 8);
    ADD_FAILURE() << "the partition read every input";
  } catch (const std::exception& e) {
    EXPECT_NE(std::string_view{e.what()}.find("unreadable input"),
              std::string_view::npos)
      << e.what();
  }
}

}  // namespace
