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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/exception/binder_exception.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/uuid.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/secret/secret.hpp>
#include <iresearch/main/secret/secret_manager.hpp>
#include <iresearch/main/secret/secret_storage.hpp>
#include <iresearch/planner/bound_statement.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "app/embedded.h"

namespace {

using duckdb::BaseSecret;
using duckdb::CatalogTransaction;
using duckdb::CreateSecretInput;
using duckdb::Identifier;
using duckdb::KeyValueSecret;
using duckdb::OnCreateConflict;
using duckdb::OnEntryNotFound;
using duckdb::SecretEntry;
using duckdb::SecretManager;
using duckdb::SecretMatch;
using duckdb::SecretPersistType;

std::unique_ptr<BaseSecret> CreateDemoSecret(duckdb::ClientContext&,
                                             CreateSecretInput& input) {
  auto scope = input.scope;
  if (scope.empty()) {
    scope.emplace_back();
  }
  return std::make_unique<KeyValueSecret>(std::move(scope), input.type,
                                          input.provider, input.name);
}

// SereneDB registers providers with the manager directly. HTTPFS is built in,
// so the S3 cases must run even without an extension loader.
void RegisterDemoSecret(SecretManager& manager, const std::string& name) {
  duckdb::SecretType type{
    .name = Identifier{name},
    .deserializer = KeyValueSecret::Deserialize<KeyValueSecret>,
    .default_provider = "config",
    .extension = absl::StrCat("demo_secret_type_", name),
  };
  manager.RegisterSecretType(type);
  manager.RegisterSecretFunction({.secret_type = name,
                                  .provider = "config",
                                  .function = CreateDemoSecret,
                                  .named_parameters = {}},
                                 OnCreateConflict::ERROR_ON_CONFLICT);
}

// The old CatalogSetSecretStorage hook is gone. Each registered backend needs
// its own entries so equal scopes in different stores can compete for a match.
class TestSecretStorage final : public duckdb::SecretStorage {
 public:
  TestSecretStorage(const std::string& name, int64_t offset)
    : SecretStorage{name, offset}, _entries{name} {
    persistent = true;
  }

  std::unique_ptr<SecretEntry> StoreSecret(
    std::unique_ptr<const BaseSecret> secret, OnCreateConflict conflict,
    duckdb::optional_ptr<CatalogTransaction> transaction) final {
    auto entry = _entries.StoreSecret(std::move(secret), conflict, transaction);
    if (entry) {
      entry->persist_type = SecretPersistType::PERSISTENT;
      absl::MutexLock lock{_mutex};
      _writes.push_back(entry->secret->GetName().GetIdentifierName());
    }
    return entry;
  }

  std::vector<SecretEntry> AllSecrets(
    duckdb::optional_ptr<CatalogTransaction> transaction) final {
    auto entries = _entries.AllSecrets(transaction);
    for (auto& entry : entries) {
      entry.persist_type = SecretPersistType::PERSISTENT;
    }
    return entries;
  }

  void DropSecretByName(
    const Identifier& name, OnEntryNotFound on_not_found,
    duckdb::optional_ptr<CatalogTransaction> transaction) final {
    _entries.DropSecretByName(name, on_not_found, transaction);
    absl::MutexLock lock{_mutex};
    _removals.push_back(name.GetIdentifierName());
  }

  SecretMatch LookupSecret(
    const std::string& path, const std::string& type,
    duckdb::optional_ptr<CatalogTransaction> transaction) final {
    SecretMatch best;
    for (auto& entry : AllSecrets(transaction)) {
      if (entry.secret->GetType() == type) {
        best = SelectBestMatch(entry, path, tie_break_offset, best);
      }
    }
    return best;
  }

  std::unique_ptr<SecretEntry> GetSecretByName(
    const std::string& name,
    duckdb::optional_ptr<CatalogTransaction> transaction) final {
    auto entry = _entries.GetSecretByName(name, transaction);
    if (entry) {
      entry->persist_type = SecretPersistType::PERSISTENT;
    }
    return entry;
  }

  bool IncludeInLookups() final {
    absl::MutexLock lock{_mutex};
    return _include;
  }

  void ExcludeFromLookups() {
    absl::MutexLock lock{_mutex};
    _include = false;
  }

  void CheckRequests(const std::vector<std::string>& writes,
                     const std::vector<std::string>& removals) {
    absl::MutexLock lock{_mutex};
    EXPECT_EQ(_writes, writes);
    EXPECT_EQ(_removals, removals);
  }

 private:
  duckdb::TransactionSecretStorage _entries;
  absl::Mutex _mutex;
  std::vector<std::string> _writes;
  std::vector<std::string> _removals;
  bool _include = true;
};

TestSecretStorage& AddStorage(SecretManager& manager, const std::string& name,
                              int64_t offset) {
  auto storage = std::make_unique<TestSecretStorage>(name, offset);
  auto& result = *storage;
  manager.LoadSecretStorage(std::move(storage));
  return result;
}

struct SecretRow {
  std::string_view name;
  std::string_view storage;
};

// SereneDB exposes the secret listing as sdb_secrets().
void CheckListing(duckdb::Connection& con, std::string_view sql,
                  std::span<const SecretRow> expected) {
  auto result = con.Query(sql);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), expected.size());
  auto& rows = result->Collection();
  for (size_t i = 0; i < expected.size(); ++i) {
    SCOPED_TRACE(i);
    EXPECT_EQ(rows.GetValue(0, i).ToString(), expected[i].name);
    EXPECT_EQ(rows.GetValue(1, i).ToString(), expected[i].storage);
  }
}

void CheckLookup(duckdb::Connection& con, std::string_view sql,
                 std::string_view expected) {
  auto result = con.Query(sql);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->Collection().GetValue(0, 0).ToString(), expected);
}

class SecretStorageTest : public ::testing::Test {
 protected:
  void SetUp() final {
    auto root = std::filesystem::temp_directory_path() /
                duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID());
    ASSERT_TRUE(std::filesystem::create_directory(root));
    _root = std::move(root);
  }

  void TearDown() final {
    if (!_root.empty()) {
      std::filesystem::remove_all(_root);
    }
  }

  std::filesystem::path _root;

  duckdb::DuckDB NewDatabase() {
    // All settings and registrations belong to one test. Keep even the default
    // persistent directory under its private root before the first lookup.
    duckdb::DBConfig config;
    config.SetOptionByName("secret_directory",
                           duckdb::Value{(_root / "secrets").string()});
    config.SetOptionByName("temp_directory",
                           duckdb::Value{(_root / "temp").string()});
    return sdb::app::NewInstance(config);
  }

  duckdb::Connection Connect(duckdb::DuckDB& db) {
    duckdb::Connection con{db};
    con
      .Query(absl::StrCat("SET home_directory = ",
                          duckdb::Value{_root.string()}.ToSQLString()))
      ->ThrowIfError();
    return con;
  }

  void EnablePersistence(duckdb::Connection& con, std::string_view directory) {
    con.Query("SET allow_persistent_secrets = true")->ThrowIfError();
    const duckdb::Value path{(_root / directory).string()};
    con.Query(absl::StrCat("SET secret_directory = ", path.ToSQLString()))
      ->ThrowIfError();
  }

  void CheckCollision(const std::string& name, int64_t offset,
                      bool manager_first, std::string_view error) {
    auto db = NewDatabase();
    auto con = Connect(db);
    con.Query("SET allow_persistent_secrets = false")->ThrowIfError();
    auto& manager = SecretManager::Get(*db.instance);
    auto storage = std::make_unique<TestSecretStorage>(name, offset);
    constexpr std::string_view kList = "FROM sdb_secrets()";
    if (manager_first) {
      con.Query(kList)->ThrowIfError();
      EXPECT_THROW(manager.LoadSecretStorage(std::move(storage)),
                   duckdb::InvalidConfigurationException);
    } else {
      manager.LoadSecretStorage(std::move(storage));
      auto result = con.Query(kList);
      ASSERT_TRUE(result->HasError());
      EXPECT_TRUE(absl::StrContains(result->GetError(), error))
        << result->GetError();
    }
  }
};

TEST_F(SecretStorageTest, LookupByTypeWithIdenticalScopes) {
  auto db = NewDatabase();
  auto con = Connect(db);
  con.Query("SET allow_persistent_secrets = false")->ThrowIfError();
  auto& manager = SecretManager::Get(*db.instance);
  RegisterDemoSecret(manager, "secret_type_1");
  RegisterDemoSecret(manager, "secret_type_2");
  con.Query("CREATE SECRET s1 (TYPE secret_type_1, SCOPE '')")->ThrowIfError();
  con.Query("CREATE SECRET s2 (TYPE secret_type_2, SCOPE '')")->ThrowIfError();
  CheckLookup(
    con, "SELECT name FROM which_secret('blablabla', 'secret_type_1')", "s1");
  CheckLookup(
    con, "SELECT name FROM which_secret('blablabla', 'secret_type_2')", "s2");
}

TEST_F(SecretStorageTest, CustomStorage) {
  auto db = NewDatabase();
  auto con = Connect(db);
  auto& manager = SecretManager::Get(*db.instance);
  auto& storage = AddStorage(manager, "test_storage", 30);
  EnablePersistence(con, "custom_secret_storage_cpp_1");
  con.Query("CREATE SECRET s1 IN TEST_STORAGE (TYPE S3, SCOPE 's3://foo')")
    ->ThrowIfError();
  con
    .Query(
      "CREATE PERSISTENT SECRET s2 IN test_storage "
      "(TYPE S3, SCOPE 's3://')")
    ->ThrowIfError();
  con.Query("CREATE TEMPORARY SECRET s2 (TYPE S3, SCOPE 's3://')")
    ->ThrowIfError();
  RegisterDemoSecret(manager, "test");
  con
    .Query(
      "CREATE SECRET s1_test_type IN TEST_STORAGE "
      "(TYPE test, SCOPE 's3://foo/bar.csv')")
    ->ThrowIfError();

  constexpr SecretRow kExpected[] = {
    {"s1", "test_storage"},
    {"s2", "memory"},
    {"s2", "test_storage"},
    {"s1_test_type", "test_storage"},
  };
  CheckListing(con,
               "SELECT name, storage FROM sdb_secrets() "
               "ORDER BY type, name, storage",
               kExpected);

  // The system snapshot predates user DDL. Context-free readers need the
  // latest committed view to see both copies of s2.
  auto transaction =
    CatalogTransaction::GetLatestCommittedTransaction(*db.instance);
  EXPECT_THROW(manager.GetSecretByName(transaction, "s2"),
               duckdb::InvalidConfigurationException);
  auto secret = manager.GetSecretByName(transaction, "s2", "test_storage");
  ASSERT_TRUE(secret);
  EXPECT_EQ(secret->storage_mode, "test_storage");
  EXPECT_EQ(secret->secret->GetName(), "s2");

  CheckLookup(con, "SELECT name FROM which_secret('s3://foo/bar.csv', 'S3')",
              "s1");
  storage.ExcludeFromLookups();
  CheckLookup(con, "SELECT name FROM which_secret('s3://foo/bar.csv', 's3')",
              "s2");
  con.Query("DROP TEMPORARY SECRET s2")->ThrowIfError();
  con.Query("DROP SECRET s2 FROM test_storage")->ThrowIfError();
  con.Query("DROP SECRET s1")->ThrowIfError();
  storage.CheckRequests({"s1", "s2", "s1_test_type"}, {"s2", "s1"});
}

TEST_F(SecretStorageTest, CustomStorageTieBreak) {
  auto db = NewDatabase();
  auto con = Connect(db);
  EnablePersistence(con, "custom_secret_storage_cpp_2");
  auto& manager = SecretManager::Get(*db.instance);
  auto& after = AddStorage(manager, "test_storage_after", 30);
  auto& before = AddStorage(manager, "test_storage_before", 0);
  con.Query("CREATE TEMPORARY SECRET s1 (TYPE S3)")->ThrowIfError();
  con.Query("CREATE SECRET s2 IN test_storage_after (TYPE S3)")->ThrowIfError();
  con.Query("CREATE SECRET s3 IN test_storage_before (TYPE S3)")
    ->ThrowIfError();

  constexpr SecretRow kExpected[] = {
    {"s1", "memory"},
    {"s2", "test_storage_after"},
    {"s3", "test_storage_before"},
  };
  CheckListing(con,
               "SELECT name, storage FROM sdb_secrets() "
               "ORDER BY name, storage",
               kExpected);

  constexpr std::string_view kLookup =
    "SELECT name FROM which_secret('s3://', 's3')";
  CheckLookup(con, kLookup, "s3");
  con.Query("DROP SECRET s3")->ThrowIfError();
  CheckLookup(con, kLookup, "s1");
  con.Query("DROP SECRET s1")->ThrowIfError();
  CheckLookup(con, kLookup, "s2");
  con.Query("DROP SECRET s2")->ThrowIfError();
  after.CheckRequests({"s2"}, {"s2"});
  before.CheckRequests({"s3"}, {"s3"});
}

TEST_F(SecretStorageTest, TieBreakCollisionAtInitialization) {
  CheckCollision("failing_storage", 10, false, "tie break score collides");
}

TEST_F(SecretStorageTest, TieBreakCollisionAfterInitialization) {
  CheckCollision("failing_storage", 10, true, "tie break score collides");
}

TEST_F(SecretStorageTest, NameCollisionAfterInitialization) {
  CheckCollision("memory", 50, true, "already registered");
}

TEST_F(SecretStorageTest, NameCollisionAtInitialization) {
  CheckCollision("memory", 50, false, "already registered");
}

CreateSecretInput TransactionSecretInput(const char* name, const char* scope) {
  return {
    .type = "transaction_secret_type",
    .provider = "config",
    .storage_type = "",
    .name = name,
    .scope = {scope},
    .options = {},
    .on_conflict = OnCreateConflict::ERROR_ON_CONFLICT,
    .persist_type = SecretPersistType::TRANSACTION,
  };
}

void CheckTransactionMatch(SecretManager& manager,
                           CatalogTransaction transaction,
                           const char* expected) {
  auto match = manager.LookupSecret(transaction, "s3://bucket/data.parquet",
                                    "transaction_secret_type");
  ASSERT_TRUE(match.HasMatch());
  EXPECT_EQ(match.GetSecret().GetName(), expected);
}

TEST_F(SecretStorageTest, TransactionIsolationAndCleanup) {
  auto db = NewDatabase();
  auto owner = Connect(db);
  auto other = Connect(db);
  auto& manager = SecretManager::Get(*db.instance);
  RegisterDemoSecret(manager, "transaction_secret_type");
  owner
    .Query(
      "CREATE SECRET global_secret "
      "(TYPE transaction_secret_type, SCOPE 's3://bucket')")
    ->ThrowIfError();

  owner.Query("BEGIN TRANSACTION READ ONLY")->ThrowIfError();
  auto input = TransactionSecretInput("transaction_secret", "s3://bucket");
  auto created = manager.CreateSecret(*owner.context, input);
  ASSERT_TRUE(created);
  EXPECT_EQ(created->persist_type, SecretPersistType::TRANSACTION);
  EXPECT_EQ(created->storage_mode, SecretManager::TRANSACTION_STORAGE_NAME);

  auto transaction =
    CatalogTransaction::GetSystemCatalogTransaction(*owner.context);
  CheckTransactionMatch(manager, transaction, "transaction_secret");
  EXPECT_TRUE(manager.GetSecretByName(transaction, "transaction_secret"));
  EXPECT_TRUE(absl::c_any_of(
    manager.AllSecrets(transaction), [](const SecretEntry& entry) {
      return entry.secret->GetName() == "transaction_secret";
    }));

  other.BeginTransaction();
  auto other_transaction =
    CatalogTransaction::GetSystemCatalogTransaction(*other.context);
  EXPECT_FALSE(
    manager.GetSecretByName(other_transaction, "transaction_secret"));
  CheckTransactionMatch(manager, other_transaction, "global_secret");
  other.Rollback();

  owner.Commit();
  owner.BeginTransaction();
  transaction = CatalogTransaction::GetSystemCatalogTransaction(*owner.context);
  EXPECT_FALSE(manager.GetSecretByName(transaction, "transaction_secret"));
  CheckTransactionMatch(manager, transaction, "global_secret");

  auto rollback = TransactionSecretInput("rollback_secret", "s3://rollback");
  ASSERT_TRUE(manager.CreateSecret(*owner.context, rollback));
  owner.Rollback();
  owner.BeginTransaction();
  transaction = CatalogTransaction::GetSystemCatalogTransaction(*owner.context);
  EXPECT_FALSE(manager.GetSecretByName(transaction, "rollback_secret"));
  owner.Rollback();
}

TEST_F(SecretStorageTest, TransactionValidationAndConflicts) {
  auto db = NewDatabase();
  auto con = Connect(db);
  auto& manager = SecretManager::Get(*db.instance);
  RegisterDemoSecret(manager, "transaction_secret_type");
  con.BeginTransaction();
  auto input = TransactionSecretInput("conflicting_secret", "s3://original");
  auto transaction =
    CatalogTransaction::GetSystemCatalogTransaction(*con.context);
  EXPECT_THROW(manager.BindCreateSecret(transaction, input),
               duckdb::BinderException);
  ASSERT_TRUE(manager.CreateSecret(*con.context, input));
  EXPECT_THROW(manager.CreateSecret(*con.context, input),
               duckdb::InvalidInputException);
  input.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  EXPECT_FALSE(manager.CreateSecret(*con.context, input));
  input.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
  input.scope = {"s3://replacement"};
  ASSERT_TRUE(manager.CreateSecret(*con.context, input));
  auto stored = manager.GetSecretByName(transaction, "conflicting_secret");
  ASSERT_TRUE(stored);
  ASSERT_FALSE(stored->secret->GetScope().empty());
  EXPECT_EQ(stored->secret->GetScope()[0], "s3://replacement");
  manager.DropSecretByName(transaction, "conflicting_secret",
                           OnEntryNotFound::THROW_EXCEPTION,
                           SecretPersistType::TRANSACTION);
  EXPECT_FALSE(manager.GetSecretByName(transaction, "conflicting_secret"));

  input.name = "explicit_storage";
  input.storage_type = SecretManager::TEMPORARY_STORAGE_NAME;
  EXPECT_THROW(manager.CreateSecret(*con.context, input),
               duckdb::InvalidInputException);
  con.Rollback();

  // The registration API now requires a client context. At the system
  // transaction boundary, binding must fail before a secret becomes visible.
  input.storage_type = "";
  input.on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
  const auto system = CatalogTransaction::GetSystemTransaction(*db.instance);
  EXPECT_THROW(manager.BindCreateSecret(system, input),
               duckdb::BinderException);
  EXPECT_FALSE(manager.GetSecretByName(system, input.name.GetIdentifierName()));
}

}  // namespace
