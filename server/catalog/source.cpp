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

#include "catalog/source.h"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>

#include <iresearch/common/string_util.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "catalog/builtin.h"
#include "catalog/plan_uses.h"
#include "catalog/remote_files.h"
#include "catalog/secret.h"
#include "catalog/transaction.h"
#include "catalog/view.h"

namespace sdb::catalog {
namespace {

constexpr uint8_t kNotConnected = 0xFF;
constexpr size_t kMaxQueries = 1024;
constexpr std::string_view kSecret = "secret";
constexpr std::string_view kReadOnly = "read_only";
constexpr std::string_view kMaxStaleness = "max_staleness";

std::span<const SourceOption> CommonOptions() {
  static const SourceOption kOptions[] = {
    {
      .name = kReadOnly,
      .type = duckdb::LogicalType::BOOLEAN,
      .any_owner = true,
    },
    {
      .name = kMaxStaleness,
      .type = duckdb::LogicalType::INTERVAL,
      .any_owner = true,
    },
  };
  return kOptions;
}

bool IsCommon(std::string_view name) noexcept {
  return name == kReadOnly || name == kMaxStaleness;
}

const Object* FindWrapper(std::string_view source) {
  return Builtins::Get().Find(
    Kind::Wrapper, absl::StrCat(absl::AsciiStrToLower(source), "_fdw"));
}

const SourceKind& SourceKindOf(const ServerDefinition& server) {
  return Builtins::Get()
    .Version()
    .Find(server.wrapper)
    ->As<WrapperDefinition>()
    .source;
}

const SourceOption* FindOption(const SourceKind& kind,
                               std::string_view name) {
  const auto named = [&](const SourceOption& option) {
    return absl::EqualsIgnoreCase(option.name, name) ||
           (!option.alias.empty() &&
            absl::EqualsIgnoreCase(option.alias, name));
  };
  if (const auto it = absl::c_find_if(kind.options, named);
      it != kind.options.end()) {
    return &*it;
  }
  const auto common = CommonOptions();
  const auto it = absl::c_find_if(common, named);
  return it == common.end() ? nullptr : &*it;
}

const SourceOption& GetOption(const SourceKind& kind, std::string_view name) {
  if (const auto* option = FindOption(kind, name)) {
    return *option;
  }
  std::vector<std::string> names{std::string{kSecret}};
  for (const auto options : {kind.options, CommonOptions()}) {
    for (const auto& option : options) {
      names.emplace_back(option.name);
    }
  }
  const auto near = duckdb::StringUtil::TopNJaroWinkler(names, name, 1);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FDW_INVALID_OPTION_NAME),
    ERR_MSG("invalid option \"", name, "\""),
    ERR_HINT("Perhaps you meant the option \"", near.front(), "\"."));
}

bool IsRestricted(duckdb::ClientContext& context, const Object& server) {
  if (server.header.owner == 0 || IsSession(server.header.oid)) {
    return false;
  }
  const auto& view = context.View();
  const auto superuser = [&](const CatalogVersion& version) {
    const auto* role = version.Roles().Find(server.header.owner);
    return role && role->superuser;
  };
  return !superuser(view.Stored()) || !superuser(view.Newest());
}

SecretsOf SecretsFor(duckdb::ClientContext& context, const Object& server) {
  return IsSession(server.header.oid)    ? SecretsOf::Session
         : IsRestricted(context, server) ? SecretsOf::Nobody
                                         : SecretsOf::InstanceOnly;
}

ObjectPtr SecretFor(duckdb::ClientContext& context, const SourceKind& kind,
                    const ServerDefinition& server, SecretsOf secrets) {
  if (secrets == SecretsOf::Nobody || kind.secret_type.empty()) {
    return nullptr;
  }
  return server.secret != 0
           ? context.View().Find(server.secret)
           : FindSecretByName(context, secrets,
                              absl::StrCat("__default_", kind.secret_type));
}

Options SettingsOf(duckdb::ClientContext& context,
                   const ServerDefinition& definition, SecretsOf secrets) {
  const auto& kind = SourceKindOf(definition);
  auto settings = definition.options;
  settings.erase(kReadOnly);
  settings.erase(kMaxStaleness);
  if (secrets == SecretsOf::Nobody) {
    for (const auto& option : kind.options) {
      if (!option.forced.empty()) {
        settings.insert_or_assign(std::string{option.name},
                                  duckdb::Value{std::string{option.forced}});
      }
    }
    return settings;
  }
  const auto secret = SecretFor(context, kind, definition, secrets);
  if (!secret) {
    return settings;
  }
  const auto values = ValuesOf(&context, *secret);
  for (const auto& [name, value] : values->secret_map) {
    if (value.IsNull()) {
      continue;
    }
    const auto* option = FindOption(kind, name);
    settings.try_emplace(option ? std::string{option->name}
                                : absl::AsciiStrToLower(name),
                         value);
  }
  return settings;
}

std::string TextOf(const SourceKind& kind, const Options& settings,
                   bool restricted) {
  auto text = absl::StrCat(kind.name, restricted ? " restricted" : "");
  for (const auto& [name, value] : settings) {
    const auto printed = value.ToString();
    absl::StrAppend(&text, "\n", name, " ", printed.size(), " ", printed);
  }
  return text;
}

std::string KeyOf(NameSet set, const RemotePath& path,
                  const duckdb::BoundAtClause* at) {
  std::string key = absl::StrCat(static_cast<uint32_t>(set));
  for (const auto& part : path) {
    absl::StrAppend(&key, " ", part.size(), " ", part);
  }
  if (at) {
    absl::StrAppend(&key, " at ", std::string_view{at->Unit()}, " ",
                    at->GetValue().ToString());
  }
  return key;
}

bool IsIn(const RemotePath& path, const RemotePath& parent) {
  return parent.size() <= path.size() &&
         std::equal(parent.begin(), parent.end(), path.begin());
}

uint64_t NextNumber() noexcept {
  constinit static std::atomic<uint64_t> gNext{1};
  return gNext.fetch_add(1, std::memory_order_relaxed);
}

const AsOf& Oldest(const AsOf& asked, const std::optional<AsOf>& snapshot) {
  return snapshot && snapshot->question < asked.question ? *snapshot : asked;
}

absl::Duration MaxStalenessOf(const Object& server) {
  const auto& definition = server.As<ServerDefinition>();
  const auto it = definition.options.find(kMaxStaleness);
  return it == definition.options.end()
           ? SourceKindOf(definition).max_staleness
           : absl::Microseconds(duckdb::Interval::GetMicro(
               it->second.GetValue<duckdb::interval_t>()));
}

bool IsReadOnly(const ServerDefinition& server) {
  const auto it = server.options.find(kReadOnly);
  return it != server.options.end() &&
         duckdb::BooleanValue::Get(it->second);
}

}  // namespace

void RemoteSink::Written(duckdb::DataChunk&) { SDB_ASSERT(false); }

std::shared_ptr<RemoteObject> RemoteSession::Planned(
  RemoteCall& call, const duckdb::SQLStatement&, const RemotePath&) {
  ThrowRemoteCannot(call.server, "create tables");
}

bool RemoteSession::Unchanged(RemoteCall&, const RemoteObject&) {
  return false;
}

std::vector<std::unique_ptr<RemoteRows>> RemoteSession::Read(
  RemoteCall& call, const RemoteObject&, const ReadRequest&) {
  ThrowRemoteCannot(call.server, "read rows");
}

duckdb::TableFunction RemoteSession::Files(
  RemoteCall& call, const std::shared_ptr<const RemoteObject>&,
  const duckdb::BoundAtClause*, std::unique_ptr<duckdb::FunctionData>&) {
  ThrowRemoteCannot(call.server, "read files");
}

std::unique_ptr<RemoteRows> RemoteSession::Fetch(RemoteCall& call,
                                                 const RemoteObject&,
                                                 duckdb::DataChunk&,
                                                 std::span<const uint32_t>) {
  ThrowRemoteCannot(call.server, "find rows by their key");
}

FetchCost RemoteSession::Fetches(RemoteCall&, const RemoteObject&) {
  return FetchCost::None;
}

std::unique_ptr<FileLayout> RemoteSession::Layout(RemoteCall&,
                                                  const RemoteObject&,
                                                  const WriteRequest&) {
  return nullptr;
}

std::unique_ptr<RemoteSink> RemoteSession::Write(RemoteCall& call,
                                                 const RemoteObject&,
                                                 const WriteRequest&) {
  ThrowRemoteCannot(call.server, "write rows");
}

void RemoteSession::Change(RemoteCall& call, const duckdb::SQLStatement&,
                           const RemotePath&) {
  ThrowRemoteCannot(call.server, "change objects");
}

std::shared_ptr<RemoteObject> RemoteSession::DescribeQuery(RemoteCall& call,
                                                           const std::string&,
                                                           bool) {
  ThrowRemoteCannot(call.server, "run statements as text");
}

Descriptions::Entry::Entry(NameSet set, RemotePath path,
                           const duckdb::BoundAtClause* at)
  : set{set},
    path{std::move(path)},
    at{at ? std::make_unique<const duckdb::BoundAtClause>(*at) : nullptr} {}

AsOf Descriptions::Next() {
  return {.question = ++_questions, .time = absl::Now()};
}

AsOf Descriptions::Now() {
  absl::MutexLock lock{&_mutex};
  return Next();
}

Described Descriptions::Get(RemoteCall& call, RemoteSession& session,
                            NameSet set, const RemotePath& path,
                            const duckdb::BoundAtClause* at,
                            absl::Duration max_staleness) {
  const auto key = KeyOf(set, path, at);
  for (;;) {
    std::shared_ptr<Entry> entry;
    std::shared_ptr<const RemoteObject> known;
    AsOf asked;
    {
      absl::MutexLock lock{&_mutex};
      auto& slot = _entries.try_emplace(key).first->second;
      if (!slot) {
        slot = std::make_shared<Entry>(set, path, at);
      }
      entry = slot;
      const auto oldest = absl::Now() - max_staleness;
      if (!call.fresh && entry->object && entry->answer.time >= oldest) {
        return {.object = entry->object};
      }
      if (call.fresh || !entry->asking.load(std::memory_order_relaxed) ||
          entry->question.time < oldest) {
        entry->asking.store(true, std::memory_order_relaxed);
        asked = entry->question = Next();
        known = entry->object;
      }
    }
    if (asked.question == 0) {
      call.session.Await(
        [&] { return !entry->asking.load(std::memory_order_acquire); });
      call.session.InterruptCheck();
      continue;
    }
    const absl::Cleanup answered = [&] {
      {
        absl::MutexLock lock{&_mutex};
        if (entry->question.question == asked.question) {
          entry->asking.store(false, std::memory_order_release);
        }
      }
      duckdb::ClientContext::Notify();
    };
    if (known && !call.fresh && session.Unchanged(call, *known)) {
      absl::MutexLock lock{&_mutex};
      if (entry->object == known) {
        entry->answer = Oldest(asked, session.State().as_of);
      }
      return {.object = std::move(known), .asked = true};
    }
    auto described = session.Describe(call, set, path, at);
    absl::MutexLock lock{&_mutex};
    return {
      .object = Keep(key, entry, Oldest(asked, session.State().as_of),
                     std::move(described)),
      .asked = true,
    };
  }
}

void Descriptions::Put(NameSet set, const AsOf& as_of,
                       std::shared_ptr<RemoteObject> object) {
  const auto key = KeyOf(set, object->path, nullptr);
  absl::MutexLock lock{&_mutex};
  auto entry = _entries.try_emplace(key).first->second;
  if (!entry) {
    entry = std::make_shared<Entry>(set, object->path, nullptr);
    _entries.insert_or_assign(key, entry);
  }
  Keep(key, entry, as_of, std::move(object));
}

std::shared_ptr<const RemoteObject> Descriptions::Keep(
  std::string_view key, const std::shared_ptr<Entry>& entry, const AsOf& as_of,
  std::shared_ptr<RemoteObject> object) {
  const auto known = entry->object;
  if (object) {
    object->number =
      known && object->version != 0 && object->version == known->version
        ? known->number
        : NextNumber();
  }
  if (as_of.question < entry->answer.question) {
    return object;
  }
  if (known) {
    _numbers.erase(known->number);
  }
  entry->answer = as_of;
  entry->object = object;
  if (object) {
    _numbers.insert_or_assign(object->number, entry);
  } else if (const auto it = _entries.find(key);
             it != _entries.end() && it->second == entry) {
    _entries.erase(it);
  }
  return object;
}

std::shared_ptr<const RemoteObject> Descriptions::GetQuery(
  RemoteCall& call, RemoteSession& session, const std::string& text,
  bool in_transaction, absl::Duration max_staleness) {
  AsOf asked;
  {
    absl::MutexLock lock{&_mutex};
    asked = Next();
    if (const auto it = _queries.find(text);
        it != _queries.end() &&
        it->second.read_at >= asked.time - max_staleness) {
      return it->second.object;
    }
  }
  std::shared_ptr<const RemoteObject> object =
    session.DescribeQuery(call, text, in_transaction);
  absl::MutexLock lock{&_mutex};
  if (_forgotten < asked.question) {
    if (_queries.size() == kMaxQueries) {
      _queries.clear();
    }
    _queries.insert_or_assign(
      text, Query{.object = object, .read_at = asked.time});
  }
  return object;
}

bool Descriptions::Holds(RemoteCall& call, RemoteSession& session,
                         uint64_t number, absl::Duration max_staleness) {
  std::shared_ptr<Entry> entry;
  {
    absl::MutexLock lock{&_mutex};
    const auto it = _numbers.find(number);
    if (it == _numbers.end()) {
      return false;
    }
    entry = it->second;
    if (entry->answer.time >= absl::Now() - max_staleness) {
      return true;
    }
  }
  const auto described =
    Get(call, session, entry->set, entry->path, entry->at.get(), max_staleness);
  return described.object && described.object->number == number;
}

void Descriptions::Forget(const RemotePath& path) {
  absl::MutexLock lock{&_mutex};
  const auto now = Next();
  _forgotten = now.question;
  _queries.clear();
  absl::erase_if(_entries, [&](const auto& named) {
    auto& entry = *named.second;
    if (!IsIn(entry.path, path)) {
      return false;
    }
    entry.answer = now;
    if (entry.object) {
      _numbers.erase(entry.object->number);
      entry.object = nullptr;
    }
    return !entry.asking.load(std::memory_order_relaxed);
  });
}

void Descriptions::ForgetQuery(std::string_view text) {
  absl::MutexLock lock{&_mutex};
  _queries.erase(text);
}

Source::Source() noexcept
  : _number{[] {
      constinit static std::atomic<uint32_t> gNext{1};
      return gNext.fetch_add(1, std::memory_order_relaxed);
    }()},
    _commit{kNotConnected} {}

CommitKind Source::Connected(RemoteCall& call) {
  const auto known = _commit.load(std::memory_order_acquire);
  if (known != kNotConnected) {
    return static_cast<CommitKind>(known);
  }
  const auto commit = Connect(call);
  _commit.store(static_cast<uint8_t>(commit), std::memory_order_release);
  return commit;
}

Sources& Sources::Get() {
  static absl::NoDestructor<Sources> gSources;
  return *gSources;
}

std::shared_ptr<Source> Sources::With(const SourceKind& kind,
                                      const Options& settings,
                                      bool restricted) {
  auto text = TextOf(kind, settings, restricted);
  absl::MutexLock lock{&_mutex};
  if (const auto it = _sources.find(text); it != _sources.end()) {
    if (auto source = it->second.lock()) {
      return source;
    }
  }
  absl::erase_if(_sources,
                 [](const auto& named) { return named.second.expired(); });
  auto source = kind.make(settings, restricted);
  _sources.insert_or_assign(std::move(text), source);
  _any.store(true, std::memory_order_relaxed);
  return source;
}

std::shared_ptr<Source> RunningServer::SourceOf(duckdb::ClientContext& context,
                                                const Object& server) {
  const auto& definition = server.As<ServerDefinition>();
  const auto secrets = SecretsFor(context, server);
  const auto source = Sources::Get().With(
    SourceKindOf(definition), SettingsOf(context, definition, secrets),
    secrets == SecretsOf::Nobody);
  auto last = source;
  absl::MutexLock lock{&_mutex};
  _source.swap(last);
  return source;
}

std::shared_ptr<const InstanceDirectory> RunningServer::DirectoryOf(
  duckdb::ClientContext& context, const Object& server) {
  absl::MutexLock lock{&_mutex};
  if (!_directory || _loaded_from != server.definition) {
    _directory.reset();
    const auto& options = server.As<ServerDefinition>().options;
    const auto path = options.find("path");
    if (path == options.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                      ERR_MSG("option \"path\" is required for server \"",
                              server.header.name, "\""));
    }
    const auto database = options.find("database");
    _directory = std::make_shared<const InstanceDirectory>(
      context, duckdb::StringValue::Get(path->second),
      database == options.end()
        ? "postgres"
        : std::string_view{duckdb::StringValue::Get(database->second)},
      server.header.oid);
    _loaded_from = server.definition;
  }
  return _directory;
}

void RunningServer::Forget() {
  absl::MutexLock lock{&_mutex};
  if (_source) {
    _source->Known().Forget({});
  }
}

void RunningServer::Dropped() noexcept {
  std::shared_ptr<Source> source;
  std::shared_ptr<const InstanceDirectory> directory;
  absl::MutexLock lock{&_mutex};
  source.swap(_source);
  directory.swap(_directory);
}

const SourceKind& SourceKindOf(const Object& server) {
  return SourceKindOf(server.As<ServerDefinition>());
}

std::optional<RemotePath> DefaultNamespaceOf(const Object& server) {
  const auto& definition = server.As<ServerDefinition>();
  return SourceKindOf(definition).default_namespace(definition.options);
}

std::shared_ptr<ServerDefinition> AttachedServer(duckdb::ClientContext& context,
                                                 std::string_view attached,
                                                 Options options) {
  std::string type;
  if (const auto it = options.find("type"); it != options.end()) {
    type = it->second.ToString();
    options.erase(it);
  }
  if (const auto colon = attached.find(':');
      type.empty() && colon != std::string_view::npos &&
      FindWrapper(attached.substr(0, colon))) {
    type = attached.substr(0, colon);
    if (!attached.substr(colon + 1).starts_with("//")) {
      attached.remove_prefix(colon + 1);
    }
  }
  if (type.empty()) {
    if (attached.empty() || attached == ":memory:") {
      return nullptr;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("cannot tell what \"", attached, "\" is"),
      ERR_HINT("Add its type, for example (TYPE postgres) or (TYPE serenedb) "
               "for the directory of another instance."));
  }
  const auto* wrapper = FindWrapper(type);
  if (!wrapper) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("foreign-data wrapper \"",
                            absl::AsciiStrToLower(type),
                            "_fdw\" does not exist"));
  }
  auto server = std::make_shared<ServerDefinition>();
  server->wrapper = wrapper->header.oid;
  for (auto& [name, value] : options) {
    SetServerOption(context, SecretsOf::Session, *server, name,
                    std::move(value));
  }
  auto parsed = wrapper->As<WrapperDefinition>().source.parse(attached);
  for (auto& [name, value] : parsed) {
    SetServerOption(context, SecretsOf::Session, *server, name,
                    std::move(value));
  }
  return server;
}

bool HasServerOption(const ServerDefinition& server, std::string_view name) {
  if (absl::EqualsIgnoreCase(name, kSecret)) {
    return server.secret != 0;
  }
  const auto* option = FindOption(SourceKindOf(server), name);
  return option && server.options.contains(option->name);
}

void SetServerOption(duckdb::ClientContext& context, SecretsOf secrets,
                     ServerDefinition& server, std::string_view name,
                     duckdb::Value value) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("option \"", name, "\" must not be null"));
  }
  const auto& kind = SourceKindOf(server);
  if (absl::EqualsIgnoreCase(name, kSecret) && !kind.secret_type.empty()) {
    const auto secret_name = value.ToString();
    const auto secret = FindSecretByName(context, secrets, secret_name);
    if (!secret && secrets != SecretsOf::Session) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("persistent secret \"", secret_name, "\" does not exist"),
        ERR_HINT("A secret belongs to its session unless it was created with "
                 "CREATE PERSISTENT SECRET."));
    }
    if (!secret) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("secret \"", secret_name, "\" does not exist"));
    }
    server.secret = secret->header.oid;
    return;
  }
  const auto& option = GetOption(kind, name);
  if (option.type.id() == duckdb::LogicalTypeId::LIST &&
      value.type().id() != duckdb::LogicalTypeId::LIST) {
    value = duckdb::Value::LIST({value.DefaultCastAs(
      duckdb::ListType::GetChildType(option.type))});
  }
  auto converted = value.DefaultTryCastAs(option.type);
  if (!converted) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value for option \"", option.name,
                            "\": \"", value.ToString(), "\""));
  }
  server.options.insert_or_assign(std::string{option.name},
                                  std::move(*converted));
}

void DropServerOption(ServerDefinition& server, std::string_view name) {
  if (absl::EqualsIgnoreCase(name, kSecret)) {
    server.secret = 0;
    return;
  }
  server.options.erase(GetOption(SourceKindOf(server), name).name);
}

bool IsPassword(const ServerDefinition& server, std::string_view option) {
  const auto* found = FindOption(SourceKindOf(server), option);
  return found && found->password;
}

void CheckServer(const Object& server, const RoleAccess& owner) {
  if (owner.superuser || owner.IsSystem()) {
    return;
  }
  const auto& definition = server.As<ServerDefinition>();
  const auto& kind = SourceKindOf(definition);
  if (absl::c_none_of(kind.options, [](const SourceOption& option) {
        return option.any_owner;
      })) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("permission denied for foreign-data wrapper ", kind.name, "_fdw"),
      ERR_DETAIL("Only roles with the SUPERUSER attribute may own a ",
                 kind.name, "_fdw server."));
  }
  const auto refuse = [](std::string_view option) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("permission denied to use option \"", option, "\""),
                    ERR_DETAIL("Only roles with the SUPERUSER attribute may "
                               "own a server that sets it."));
  };
  if (definition.secret != 0) {
    refuse(kSecret);
  }
  bool password = false;
  for (const auto& [name, value] : definition.options) {
    const auto& option = GetOption(kind, name);
    if (!option.any_owner) {
      refuse(name);
    }
    password |= option.password && !value.ToString().empty();
  }
  if (!password) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED),
      ERR_MSG("password is required"),
      ERR_DETAIL("A server owned by a role without the SUPERUSER attribute "
                 "must set a password in its options."));
  }
}

void ConnectServer(duckdb::ClientContext& context, const Object& server) {
  auto& running = server.RunningAs<RunningServer>();
  if (!SourceKindOf(server).make) {
    running.DirectoryOf(context, server);
    return;
  }
  auto call = CallOf(context, server);
  running.SourceOf(context, server)->Connect(call);
}

std::unique_ptr<RemoteSession> BeginRemote(duckdb::ClientContext& context,
                                           const ObjectPtr& server,
                                           bool read_only) {
  auto call = CallOf(context, *server);
  auto source = server->RunningAs<RunningServer>().SourceOf(context, *server);
  const auto commit = source->Connected(call);
  read_only |= IsReadOnly(server->As<ServerDefinition>());
  auto session = source->Begin(call, read_only);
  auto& state = session->State();
  state.server = server;
  state.source = std::move(source);
  state.commit = commit;
  state.read_only = read_only;
  return session;
}

void CommitRemote(duckdb::ClientContext& context, RemoteSession& session) {
  auto& state = session.State();
  const absl::Cleanup forget = [&] {
    for (const auto& path : state.changed) {
      state.source->Known().Forget(path);
    }
  };
  auto call = CallOf(context, *state.server);
  if (session.Commit(call) == CommitResult::Unknown) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
      ERR_MSG("server \"", state.server->header.name,
              "\" did not confirm the commit"),
      ERR_HINT("The changes may be there or not. Check the data before you "
               "run the transaction again."));
  }
}

void RollbackRemote(RemoteSession& session) noexcept {
  session.Rollback();
  auto& state = session.State();
  for (const auto& path : state.changed) {
    state.source->Known().Forget(path);
  }
}

void ChangeRemote(duckdb::ClientContext& context, const ObjectPtr& server,
                  const duckdb::SQLStatement& statement,
                  const RemotePath& target) {
  auto& session = context.Transaction().Remote(context, server);
  if (session.State().read_only) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("server \"", server->header.name, "\" is read-only"));
  }
  const absl::Cleanup changed = [&] { RemoteChanged(session, target); };
  auto call = CallOf(context, *server);
  session.Change(call, statement, target);
}

void RemoteChanged(RemoteSession& session, const RemotePath& path) {
  auto& state = session.State();
  absl::erase_if(state.seen, [&](const auto& named) {
    return IsIn(named.second.object->path, path);
  });
  if (state.commit == CommitKind::None) {
    state.source->Known().Forget(path);
  } else if (!absl::c_linear_search(state.changed, path)) {
    state.changed.push_back(path);
  }
}

RemoteCall CallOf(duckdb::ClientContext& context, const Object& server) {
  return {
    .session = context,
    .server = server,
    .secrets = SecretsFor(context, server),
  };
}

std::shared_ptr<const RemoteObject> DescribeRemote(
  duckdb::ClientContext& context, const ObjectPtr& server,
  const RemotePath& path, const duckdb::BoundAtClause* at, NameSet set,
  bool fresh) {
  auto& session = context.Transaction().Remote(context, server);
  auto& state = session.State();
  auto key = KeyOf(set, path, at);
  Described described;
  if (const auto it = state.seen.find(key); it != state.seen.end() && !fresh) {
    described.object = it->second.object;
  } else {
    auto call = CallOf(context, *server);
    call.fresh = fresh;
    if (state.changed.empty()) {
      described = state.source->Known().Get(call, session, set, path, at,
                                            MaxStalenessOf(*server));
    } else if (auto object = session.Describe(call, set, path, at)) {
      object->number = NextNumber();
      described = {.object = std::move(object), .asked = true};
    }
    if (!described.object) {
      return nullptr;
    }
    state.seen.insert_or_assign(std::move(key), described);
  }
  if (context.uses) {
    context.uses->NoteRemote(server->header.oid, described.object->number);
  }
  return std::move(described.object);
}

void ListRemote(duckdb::ClientContext& context, const ObjectPtr& server,
                const RemotePath& parent,
                absl::FunctionRef<void(RemoteObject)> found) {
  auto& session = context.Transaction().Remote(context, server);
  auto& state = session.State();
  auto& known = state.source->Known();
  auto call = CallOf(context, *server);
  const auto asked = known.Now();
  session.List(call, parent, [&](RemoteObject object) {
    RemoteObject listed{.path = object.path, .kind = object.kind};
    if (!object.columns.empty()) {
      const auto set = object.kind == RemoteKind::Type ? NameSet::Types
                                                       : NameSet::Relations;
      auto described = std::make_shared<RemoteObject>(std::move(object));
      described->number = NextNumber();
      if (state.changed.empty()) {
        known.Put(set, Oldest(asked, state.as_of), described);
      }
      state.seen.try_emplace(
        KeyOf(set, listed.path, nullptr),
        Described{.object = std::move(described), .asked = true});
    }
    found(std::move(listed));
  });
}

std::shared_ptr<const RemoteObject> DescribeRemoteQuery(
  duckdb::ClientContext& context, const ObjectPtr& server,
  const std::string& text, bool in_transaction) {
  auto& session = context.Transaction().Remote(context, server);
  auto& state = session.State();
  auto call = CallOf(context, *server);
  return state.changed.empty()
           ? state.source->Known().GetQuery(call, session, text, in_transaction,
                                            MaxStalenessOf(*server))
           : session.DescribeQuery(call, text, in_transaction);
}

bool HoldsRemote(duckdb::ClientContext& context, const ObjectPtr& server,
                 uint64_t number) {
  auto& session = context.Transaction().Remote(context, server);
  auto& state = session.State();
  if (absl::c_any_of(state.seen, [&](const auto& named) {
        return named.second.object->number == number;
      })) {
    return true;
  }
  if (!state.changed.empty()) {
    return false;
  }
  auto call = CallOf(context, *server);
  return state.source->Known().Holds(call, session, number,
                                     MaxStalenessOf(*server));
}

bool AskRemoteAgain(duckdb::ClientContext& context, const ObjectPtr& server) {
  auto& state = context.Transaction().Remote(context, server).State();
  return absl::erase_if(state.seen, [&](const auto& named) {
           const auto& [object, asked] = named.second;
           if (!asked) {
             state.source->Known().Forget(object->path);
           }
           return !asked;
         }) != 0;
}

void ThrowCannotConnect(const Object& server, std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
                  ERR_MSG("could not connect to server \"", server.header.name,
                          "\": ", reason));
}

void ThrowConnectionLost(const Object& server, std::string_view reason) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CONNECTION_FAILURE),
    ERR_MSG("server \"", server.header.name, "\" closed the connection"),
    ERR_DETAIL(reason));
}

void ThrowRemoteCannot(const Object& server, std::string_view what) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("cannot ", what, " on server \"", server.header.name, "\""),
    ERR_DETAIL("Foreign-data wrapper ", SourceKindOf(server).name,
               "_fdw does not support this."));
}

}  // namespace sdb::catalog
