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

// Execution-verifies the duckdb custom-index contract the inverted-index
// BoundIndex relies on (plan doc "B3 verdict"): a non-unique custom index
// receives every insert exactly once AT COMMIT with final row ids, deletes
// arrive with re-fetched values, UPDATE decomposes into delete+insert, and
// rolled-back transactions never reach the index.

#include <gtest/gtest.h>

#include <iresearch/catalog/catalog_entry/duck_table_entry.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/execution/index/bound_index.hpp>
#include <iresearch/execution/index/index_lock.hpp>
#include <iresearch/execution/index/index_type.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/parser/parsed_data/create_info.hpp>
#include <iresearch/storage/data_table.hpp>
#include <iresearch/storage/index_storage_info.hpp>
#include <iresearch/storage/table/append_state.hpp>
#include <iresearch/storage/table_io_manager.hpp>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace sdb::connector {
namespace {

struct ProbeEvent {
  enum Kind : uint8_t {
    Append,
    Delete,
  } kind;
  std::vector<int64_t> row_ids;
  std::vector<int32_t> values;
};

struct ProbeLog {
  std::mutex mutex;
  std::vector<ProbeEvent> events;
  int build_finalize_calls = 0;

  void Record(ProbeEvent::Kind kind, duckdb::DataChunk& chunk,
              duckdb::Vector& row_ids) {
    ProbeEvent ev;
    ev.kind = kind;
    duckdb::UnifiedVectorFormat row_fmt;
    row_ids.ToUnifiedFormat(chunk.size(), row_fmt);
    duckdb::UnifiedVectorFormat val_fmt;
    chunk.data[0].ToUnifiedFormat(chunk.size(), val_fmt);
    for (duckdb::idx_t i = 0; i < chunk.size(); ++i) {
      ev.row_ids.push_back(duckdb::UnifiedVectorFormat::GetData<duckdb::row_t>(
        row_fmt)[row_fmt.sel->get_index(i)]);
      ev.values.push_back(duckdb::UnifiedVectorFormat::GetData<int32_t>(
        val_fmt)[val_fmt.sel->get_index(i)]);
    }
    std::lock_guard lock{mutex};
    events.push_back(std::move(ev));
  }
};

ProbeLog& Log() {
  static ProbeLog log;
  return log;
}

class ProbeIndex final : public duckdb::BoundIndex {
 public:
  static constexpr const char* kTypeName = "sdb_probe";

  ProbeIndex(
    const duckdb::Identifier& name, duckdb::TableIOManager& io,
    const duckdb::vector<duckdb::column_t>& column_ids,
    const duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>& exprs,
    duckdb::AttachedDatabase& db)
    : BoundIndex(name, kTypeName, duckdb::IndexConstraintType::NONE, column_ids,
                 io, exprs, db) {}

  duckdb::ErrorData Append(duckdb::IndexLock&, duckdb::DataChunk& chunk,
                           duckdb::Vector& row_ids) final {
    Log().Record(ProbeEvent::Append, chunk, row_ids);
    return {};
  }
  duckdb::ErrorData Insert(duckdb::IndexLock&, duckdb::DataChunk& chunk,
                           duckdb::Vector& row_ids) override {
    Log().Record(ProbeEvent::Append, chunk, row_ids);
    return {};
  }
  void Delete(duckdb::IndexLock&, duckdb::DataChunk& chunk,
              duckdb::Vector& row_ids) final {
    Log().Record(ProbeEvent::Delete, chunk, row_ids);
  }
  duckdb::idx_t TryDelete(
    duckdb::IndexLock& l, duckdb::DataChunk& chunk, duckdb::Vector& row_ids,
    duckdb::optional_ptr<duckdb::SelectionVector> deleted_sel,
    duckdb::optional_ptr<duckdb::SelectionVector> non_deleted_sel) final {
    Delete(l, chunk, row_ids);
    if (deleted_sel) {
      for (duckdb::idx_t i = 0; i < chunk.size(); ++i) {
        deleted_sel->set_index(i, i);
      }
    }
    return chunk.size();
  }
  std::string GetConstraintViolationMessage(duckdb::VerifyExistenceType,
                                            duckdb::idx_t,
                                            duckdb::DataChunk&) const final {
    return "probe constraint violation";
  }
  void ResetStorage(duckdb::IndexLock&) final {}
  bool MergeIndexes(duckdb::IndexLock&, duckdb::BoundIndex&) final {
    return true;
  }
  void Vacuum(duckdb::IndexLock&) final {}
  duckdb::idx_t GetInMemorySize(duckdb::IndexLock&) const final { return 0; }
  void Verify(duckdb::IndexLock&) final {}
  std::string ToString(duckdb::IndexLock&, bool) final { return "probe"; }
  void VerifyAllocations(duckdb::IndexLock&) final {}
  void VerifyBuffers(duckdb::IndexLock&) final {}
  // The index data lives outside duckdb storage; one empty allocator entry
  // makes the info IsValid() for WAL/checkpoint round-trips.
  duckdb::IndexStorageInfo FabricateStorageInfo() const {
    duckdb::IndexStorageInfo info{name};
    info.allocator_infos.emplace_back();
    return info;
  }
  duckdb::IndexStorageInfo SerializeToDisk(
    duckdb::QueryContext,
    const duckdb::case_insensitive_map_t<duckdb::Value>&) final {
    return FabricateStorageInfo();
  }
  duckdb::IndexStorageInfo SerializeToWAL(
    const duckdb::case_insensitive_map_t<duckdb::Value>&) override {
    return FabricateStorageInfo();
  }
};

struct ProbeBuildGlobalState final : duckdb::IndexBuildGlobalState {
  duckdb::unique_ptr<ProbeIndex> index;
};

struct ProbeBuildLocalState final : duckdb::IndexBuildLocalState {};

void RegisterProbeIndexType(duckdb::DatabaseInstance& db) {
  duckdb::IndexType type;
  type.name = ProbeIndex::kTypeName;
  type.build_bind = [](duckdb::IndexBuildBindInput&)
    -> duckdb::unique_ptr<duckdb::IndexBuildBindData> { return nullptr; };
  type.build_global_init = [](duckdb::IndexBuildInitGlobalStateInput& input)
    -> duckdb::unique_ptr<duckdb::IndexBuildGlobalState> {
    auto state = duckdb::make_uniq<ProbeBuildGlobalState>();
    state->index = duckdb::make_uniq<ProbeIndex>(
      input.info.GetIndexName(),
      duckdb::TableIOManager::Get(input.table.GetStorage()), input.storage_ids,
      input.expressions, input.table.GetStorage().db);
    return std::move(state);
  };
  type.build_local_init = [](duckdb::IndexBuildInitLocalStateInput&)
    -> duckdb::unique_ptr<duckdb::IndexBuildLocalState> {
    return duckdb::make_uniq<ProbeBuildLocalState>();
  };
  type.build_sink = [](duckdb::IndexBuildSinkInput& input,
                       duckdb::DataChunk& key_chunk,
                       duckdb::DataChunk& row_chunk) {
    auto& gstate = input.global_state.Cast<ProbeBuildGlobalState>();
    duckdb::IndexLock lock{*gstate.index};
    auto err = gstate.index->Append(lock, key_chunk, row_chunk.data[0]);
    if (err.HasError()) {
      err.Throw();
    }
  };
  type.build_combine = [](duckdb::IndexBuildCombineInput&) {};
  type.build_finalize = [](duckdb::IndexBuildFinalizeInput& input)
    -> duckdb::unique_ptr<duckdb::BoundIndex> {
    Log().build_finalize_calls++;
    auto& gstate = input.global_state.Cast<ProbeBuildGlobalState>();
    return std::move(gstate.index);
  };
  type.create_instance = [](duckdb::CreateIndexInput& input)
    -> duckdb::unique_ptr<duckdb::BoundIndex> {
    return duckdb::make_uniq<ProbeIndex>(input.name, input.table_io_manager,
                                         input.column_ids,
                                         input.unbound_expressions, input.db);
  };
  db.config.GetIndexTypes().RegisterIndexType(type);
}

class IndexLifecycleTest : public ::testing::Test {
 protected:
  void SetUp() final {
    Log().events.clear();
    _db = std::make_unique<duckdb::DuckDB>(nullptr);
    RegisterProbeIndexType(*_db->instance);
    _conn = std::make_unique<duckdb::Connection>(*_db);
  }
  void TearDown() final {
    _conn.reset();
    _db.reset();
  }
  void Exec(const std::string& sql) {
    auto res = _conn->Query(sql);
    ASSERT_FALSE(res->HasError()) << sql << ": " << res->GetError();
  }

  std::unique_ptr<duckdb::DuckDB> _db;
  std::unique_ptr<duckdb::Connection> _conn;
};

TEST_F(IndexLifecycleTest, AppendAtCommitWithFinalRowIds) {
  Exec("CREATE TABLE t(v INTEGER)");
  Exec("CREATE INDEX probe_idx ON t USING sdb_probe(v)");
  Log().events.clear();

  Exec("BEGIN");
  Exec("INSERT INTO t VALUES (10), (20)");
  ASSERT_TRUE(Log().events.empty());
  Exec("INSERT INTO t VALUES (30)");
  ASSERT_TRUE(Log().events.empty());
  Exec("COMMIT");

  std::vector<int64_t> rows;
  std::vector<int32_t> vals;
  for (const auto& ev : Log().events) {
    ASSERT_EQ(ev.kind, ProbeEvent::Append);
    rows.insert(rows.end(), ev.row_ids.begin(), ev.row_ids.end());
    vals.insert(vals.end(), ev.values.begin(), ev.values.end());
  }
  ASSERT_EQ(rows, (std::vector<int64_t>{0, 1, 2}));
  ASSERT_EQ(vals, (std::vector<int32_t>{10, 20, 30}));
}

TEST_F(IndexLifecycleTest, RollbackNeverReachesIndex) {
  Exec("CREATE TABLE t(v INTEGER)");
  Exec("CREATE INDEX probe_idx ON t USING sdb_probe(v)");
  Log().events.clear();

  Exec("BEGIN");
  Exec("INSERT INTO t VALUES (10)");
  Exec("ROLLBACK");
  ASSERT_TRUE(Log().events.empty());
}

TEST_F(IndexLifecycleTest, DeleteArrivesWithValues) {
  Exec("CREATE TABLE t(v INTEGER)");
  Exec("CREATE INDEX probe_idx ON t USING sdb_probe(v)");
  Exec("INSERT INTO t VALUES (10), (20), (30)");
  Log().events.clear();

  Exec("DELETE FROM t WHERE v = 20");

  ASSERT_EQ(Log().events.size(), 1u);
  const auto& ev = Log().events[0];
  ASSERT_EQ(ev.kind, ProbeEvent::Delete);
  ASSERT_EQ(ev.row_ids, (std::vector<int64_t>{1}));
  ASSERT_EQ(ev.values, (std::vector<int32_t>{20}));
}

TEST_F(IndexLifecycleTest, UpdateIsDeleteThenInsert) {
  Exec("CREATE TABLE t(v INTEGER)");
  Exec("CREATE INDEX probe_idx ON t USING sdb_probe(v)");
  Exec("INSERT INTO t VALUES (10), (20)");
  Log().events.clear();

  Exec("UPDATE t SET v = 25 WHERE v = 20");

  bool saw_delete = false;
  bool saw_append = false;
  for (const auto& ev : Log().events) {
    if (ev.kind == ProbeEvent::Delete) {
      saw_delete = true;
      ASSERT_EQ(ev.values, (std::vector<int32_t>{20}));
    } else {
      saw_append = true;
      ASSERT_EQ(ev.values, (std::vector<int32_t>{25}));
    }
  }
  ASSERT_TRUE(saw_delete);
  ASSERT_TRUE(saw_append);
}

}  // namespace
}  // namespace sdb::connector
