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

#include "tests/server/remote/test_source.hpp"

#include <absl/algorithm/container.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/vector/flat.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"

namespace sdb::catalog::test {
namespace {

constexpr std::string_view kSchema = "main";

constinit TestRemote* gRemote = nullptr;

constinit const remote::SqlDialect kDialect{
  .append_constant = [](std::string&, const duckdb::Value&) { return false; },
  .pushes_filters = [](const duckdb::ClientContext&) { return false; },
  .pushes_order = [](const duckdb::ClientContext&) { return false; },
};

class TestRows final : public RemoteRows {
 public:
  explicit TestRows(std::vector<int64_t> rows) : _rows{std::move(rows)} {}

  bool Next(duckdb::DataChunk& out) final {
    if (std::exchange(_done, true)) {
      return false;
    }
    for (auto& column : out.data) {
      absl::c_copy(_rows, duckdb::FlatVector::GetDataMutable<int64_t>(column));
    }
    out.SetChildCardinality(_rows.size());
    return true;
  }

 private:
  const std::vector<int64_t> _rows;
  bool _done = false;
};

class TestSink final : public RemoteSink {
 public:
  explicit TestSink(std::vector<int64_t>& rows) noexcept : _rows{rows} {}

  void Write(duckdb::DataChunk& rows) final {
    for (duckdb::idx_t i = 0; i != rows.size(); ++i) {
      _rows.push_back(rows.GetValue(0, i).GetValue<int64_t>());
    }
  }
  uint64_t Finish() final { return _rows.size(); }

 private:
  std::vector<int64_t>& _rows;
};

class TestSession final : public RemoteSession {
 public:
  explicit TestSession(TestRemote& remote) noexcept : _remote{remote} {}

  void List(RemoteCall&, const RemotePath& parent, std::string_view,
            absl::FunctionRef<void(RemoteObject)> found) final {
    if (parent.empty()) {
      found({.path = {std::string{kSchema}}, .kind = RemoteKind::Namespace});
      return;
    }
    _remote.With([&](const auto& tables) {
      for (const auto& [name, table] : tables) {
        found({.path = {std::string{kSchema}, name}, .named_only = true});
      }
    });
  }

  std::optional<RemoteObject> Describe(RemoteCall& call, NameSet set,
                                       const RemotePath& path,
                                       const duckdb::BoundAtClause*) final {
    if (path.front() != kSchema || set == NameSet::Types) {
      return std::nullopt;
    }
    if (set == NameSet::Schemas) {
      return RemoteObject{.path = path, .kind = RemoteKind::Namespace};
    }
    _remote.Count(&TestCounts::described);
    if (_remote.on_describe) {
      _remote.on_describe(call.session);
    }
    return _remote.With([&](const auto& tables) -> std::optional<RemoteObject> {
      const auto it = tables.find(path.back());
      if (it == tables.end()) {
        return std::nullopt;
      }
      RemoteObject object{.path = path};
      for (const auto& name : it->second.columns) {
        object.columns.push_back({
          .name = name,
          .remote_type = "bigint",
          .type = duckdb::LogicalType::BIGINT,
        });
      }
      return object;
    });
  }

  bool Unchanged(RemoteCall&, const RemoteObject&) final {
    _remote.Count(&TestCounts::compared);
    return _remote.unchanged;
  }

  std::vector<std::unique_ptr<RemoteRows>> Read(RemoteCall& call,
                                                const RemoteObject& object,
                                                const ReadRequest&) final {
    if (_remote.on_read) {
      _remote.on_read(call.session);
    }
    std::vector<std::unique_ptr<RemoteRows>> readers;
    readers.push_back(std::make_unique<TestRows>(_remote.With(
      [&](const auto& tables) { return tables.at(object.path.back()).rows; })));
    return readers;
  }

  std::unique_ptr<RemoteSink> Write(RemoteCall&, const RemoteObject& object,
                                    const WriteRequest&) final {
    _remote.Count(&TestCounts::opened);
    return std::make_unique<TestSink>(_written[object.path.back()]);
  }

  CommitResult Commit(RemoteCall& call) final {
    _remote.Count(&TestCounts::committed);
    if (_remote.on_commit) {
      _remote.on_commit(call.session);
    }
    if (_remote.answer == CommitResult::Done) {
      _remote.With([&](auto& tables) {
        for (const auto& [name, rows] : _written) {
          absl::c_copy(rows, std::back_inserter(tables.at(name).rows));
        }
      });
    }
    return _remote.answer;
  }

  void Rollback() noexcept final { _remote.Count(&TestCounts::rolled_back); }

 private:
  TestRemote& _remote;
  std::map<std::string, std::vector<int64_t>> _written;
};

class TestSource final : public Source {
 public:
  void Connect(RemoteCall&) final {}
  std::unique_ptr<RemoteSession> Begin(RemoteCall&, bool) final {
    return std::make_unique<TestSession>(*gRemote);
  }
};

}  // namespace

TestRemote::TestRemote() : _tables{{"t", {.columns = {"a"}, .rows = {1, 2}}}} {
  gRemote = this;
}

TestRemote::~TestRemote() { gRemote = nullptr; }

void AddTestSource() {
  auto wrapper = std::make_shared<WrapperDefinition>();
  wrapper->source = {
    .name = "test",
    .default_namespace =
      [](const Options&) {
        return std::optional{RemotePath{std::string{kSchema}}};
      },
    .parse = [](std::string_view) { return Options{}; },
    .make = [](const Options&, bool) -> std::shared_ptr<Source> {
      return std::make_shared<TestSource>();
    },
    .dialect = &kDialect,
    .commit = CommitKind::AtCommit,
  };
  Builtins::Get().Add(0, Kind::Wrapper, "test_fdw", std::move(wrapper));
}

}  // namespace sdb::catalog::test
