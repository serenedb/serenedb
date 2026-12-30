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

#include "server/remote/source.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/time/clock.h>

#include <tuple>
#include <utility>

#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/find_or_make.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/instance_directory.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/view.hpp"
#include "server/remote/write_files.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::catalog {
namespace {

constexpr size_t kMaxQueries = 1024;
constexpr std::string_view kSecret = "secret";
constexpr std::string_view kUri = "uri";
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

const Object* FindWrapper(std::string_view source) {
  return Builtins::Get().Find(Kind::Wrapper, absl::StrCat(source, "_fdw"));
}

const SourceKind& SourceKindOf(const ServerDefinition& server) {
  return Builtins::Get()
    .Version()
    .Find(server.wrapper)
    ->As<WrapperDefinition>()
    .source;
}

const SourceOption& GetOption(const SourceKind& kind, std::string_view name) {
  if (const auto* option = FindSourceOption(kind, name)) {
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

[[noreturn]] void ThrowForSuperusers(std::string_view option) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                  ERR_MSG("permission denied to use option \"", option, "\""),
                  ERR_DETAIL("Only roles with the SUPERUSER attribute may own "
                             "a server that sets it."));
}

bool IsRestricted(duckdb::ClientContext& context, const Object& server) {
  if (server.header.owner == 0 || IsSession(server.header.oid)) {
    return false;
  }
  const auto* owner =
    ConnectionContext::Get(context).View().Role(server.header.owner, 0);
  return !owner || !owner->superuser;
}

SecretsOf SecretsFor(duckdb::ClientContext& context, const Object& server) {
  return IsSession(server.header.oid)    ? SecretsOf::Session
         : IsRestricted(context, server) ? SecretsOf::Nobody
                                         : SecretsOf::InstanceOnly;
}

ObjectPtr SecretFor(RemoteCall& call, const SourceKind& kind) {
  if (kind.secret_type.empty() || call.secrets == SecretsOf::Nobody) {
    return nullptr;
  }
  const auto& server = call.server.As<ServerDefinition>();
  auto secret =
    server.secret != 0
      ? ConnectionContext::Get(call.session).View().Find(server.secret)
      : FindSecretByName(call.session, call.secrets,
                         absl::StrCat("__default_", kind.secret_type));
  if (secret && !kind.complete &&
      secret->As<SecretDefinition>().type != kind.secret_type) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("secret \"", secret->header.name, "\" is of type ",
              secret->As<SecretDefinition>().type, ", not ", kind.secret_type));
  }
  return secret;
}

bool HasUri(const SourceKind& kind, const Options& options) {
  return kind.dialect && options.contains(kUri);
}

Options WithUri(const SourceKind& kind, Options options) {
  if (!HasUri(kind, options)) {
    return options;
  }
  const auto uri = options.extract(options.find(kUri)).mapped().ToString();
  for (auto& [name, value] : kind.parse(uri)) {
    if (!options.contains(GetOption(kind, name).name)) {
      SetSourceOption(kind, options, name, std::move(value));
    }
  }
  return options;
}

struct Given {
  Options options;
  SecretValues::Ptr secret;
};

Given GivenTo(RemoteCall& call, const SourceKind& kind, const Object* secret) {
  Given given{
    .options = WithUri(kind, call.server.As<ServerDefinition>().options),
    .secret = secret ? ValuesOf(&call.session, *secret) : nullptr,
  };
  if (!given.secret ||
      std::string_view{given.secret->GetType()} != kind.secret_type) {
    return given;
  }
  const bool own_login =
    absl::c_any_of(kind.options, [&](const SourceOption& option) {
      return option.login && given.options.contains(option.name);
    });
  Options rest;
  for (const auto& [name, value] : given.secret->secret_map) {
    const auto* option =
      value.IsNull() ? nullptr : FindSourceOption(kind, name);
    if (option && !(own_login && option->login)) {
      rest.try_emplace(option->name, value);
    }
  }
  given.options.merge(WithUri(kind, std::move(rest)));
  return given;
}

Options SettingsOf(RemoteCall& call, const SourceKind& kind,
                   const Object* secret) {
  auto given = GivenTo(call, kind, secret);
  auto& settings = given.options;
  settings.erase(kReadOnly);
  settings.erase(kMaxStaleness);
  if (call.secrets == SecretsOf::Nobody) {
    for (const auto& option : kind.options) {
      if (!option.forced.empty()) {
        settings.insert_or_assign(std::string{option.name},
                                  duckdb::Value{std::string{option.forced}});
      }
    }
  } else if (kind.complete) {
    kind.complete(call, given.secret.get(), settings);
  }
  return std::move(settings);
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
  return it != server.options.end() && duckdb::BooleanValue::Get(it->second);
}

void ForgetChanged(const RemoteState& state) noexcept {
  absl::MutexLock lock{&state.mutex};
  for (const auto& path : state.changed) {
    state.source->Known().Forget(path);
  }
}

template<typename Gone>
bool ForgetSeen(RemoteState& state, Gone&& gone)
  ABSL_EXCLUSIVE_LOCKS_REQUIRED(state.mutex) {
  const auto before = state.replaced.size();
  for (auto it = state.seen.begin(); it != state.seen.end();) {
    const auto current = it++;
    if (gone(current->second)) {
      state.replaced.push_back(state.seen.extract(current));
    }
  }
  return state.replaced.size() != before;
}

Described* FindDescribed(duckdb::ClientContext& context, const Object& server,
                         const RemotePath& path,
                         const duckdb::BoundAtClause* at, NameSet set,
                         bool fresh) {
  auto& session =
    ConnectionContext::Get(context).Transaction().Remote(context, server);
  auto& state = session.State();
  const auto time = at ? absl::StrCat(std::string_view{at->Unit()}, " ",
                                      at->GetValue().ToString())
                       : std::string{};
  const RemoteNameView name{.set = set, .path = path, .at = time};
  auto* found = [&] -> Described* {
    if (!fresh) {
      absl::MutexLock lock{&state.mutex};
      if (const auto it = state.seen.find(name); it != state.seen.end()) {
        return &it->second;
      }
    }
    auto call = CallOf(context, server);
    call.fresh = fresh;
    Described described;
    if (state.Unchanged()) {
      described = state.source->Known().Get(call, session, name, at,
                                            MaxStalenessOf(server));
    } else if (auto changed = session.Describe(call, set, path, at)) {
      changed->number = NextNumber();
      described = {
        .object = std::make_shared<const RemoteObject>(std::move(*changed)),
        .asked = true,
      };
    }
    if (!described.object) {
      return nullptr;
    }
    absl::MutexLock lock{&state.mutex};
    if (auto before = state.seen.extract(name)) {
      state.replaced.push_back(std::move(before));
    }
    return &state.seen.try_emplace(name, std::move(described)).first->second;
  }();
  if (auto* uses = found ? ConnectionContext::Get(context).Uses() : nullptr) {
    uses->NoteRemote(server.header.oid, found->object->number);
  }
  return found;
}

RemoteKeys RenewKeys(RemoteCall& call, RemoteSession& session,
                     const duckdb::KeyValueSecret& seen) {
  auto renewed = session.RenewKeys(call, seen);
  if (renewed && renewed.get() != &seen) {
    LogRenewed(&call.session, *renewed);
  }
  return renewed;
}

std::shared_ptr<const RemoteObject> LastDescribed(const RemoteState& state,
                                                  const RemoteNameView& name) {
  {
    absl::MutexLock lock{&state.mutex};
    if (const auto it = state.seen.find(name); it != state.seen.end()) {
      return it->second.object;
    }
    if (!state.changed.empty()) {
      return nullptr;
    }
  }
  return state.source->Known().Last(name);
}

NameSet SetOf(const RemoteObject& object) noexcept {
  return object.kind == RemoteKind::Type ? NameSet::Types : NameSet::Relations;
}

const std::string* NameIn(const RemoteName& name, NameSet set,
                          std::string_view schema) noexcept {
  return name.set == set && name.at.empty() && name.path.size() == 2 &&
             name.path.front() == schema
           ? &name.path.back()
           : nullptr;
}

RemoteList ListAgain(duckdb::ClientContext& context, const Object& server,
                     RemoteSession& session, const RemotePath& parent,
                     std::string_view like) {
  auto& state = session.State();
  auto& known = state.source->Known();
  auto call = CallOf(context, server);
  const auto asked = known.Now();
  RemoteList list;
  session.List(call, parent, like, [&](RemoteObject object) {
    if (object.named_only || object.kind == RemoteKind::Namespace) {
      list.push_back(std::make_shared<const RemoteObject>(std::move(object)));
      return;
    }
    const auto set = SetOf(object);
    object.number = NextNumber();
    auto listed =
      state.Unchanged()
        ? known.Put(set, Oldest(asked, state.as_of), std::move(object))
        : std::make_shared<const RemoteObject>(std::move(object));
    absl::MutexLock lock{&state.mutex};
    list.push_back(
      state.seen
        .try_emplace(RemoteNameView{.set = set, .path = listed->path},
                     Described{.object = listed, .asked = true})
        .first->second.object);
  });
  return list;
}

std::shared_ptr<const RemoteList> ListOnce(duckdb::ClientContext& context,
                                           const Object& server,
                                           RemoteSession& session,
                                           const RemotePath& parent) {
  auto& state = session.State();
  const RemoteNameView name{.path = parent};
  {
    absl::MutexLock lock{&state.mutex};
    if (const auto it = state.listed.find(name); it != state.listed.end()) {
      return it->second;
    }
  }
  auto list = std::make_shared<const RemoteList>(
    ListAgain(context, server, session, parent, {}));
  absl::MutexLock lock{&state.mutex};
  return state.listed.try_emplace(name, std::move(list)).first->second;
}

std::unique_ptr<const Object> AsObject(const Object& server,
                                       const RemoteObject& remote,
                                       NameSet set) {
  const bool type = set == NameSet::Types;
  auto object = std::make_unique<Object>();
  object->header = {
    .parent = server.header.oid,
    .kind = type ? Kind::Type : Kind::Schema,
    .name = remote.path.back(),
  };
  if (type) {
    auto definition = std::make_shared<RemoteTypeDefinition>();
    definition->type = remote.columns.front().type;
    definition->path = remote.path;
    object->definition = std::move(definition);
  } else {
    object->definition = std::make_shared<const SchemaDefinition>();
  }
  return object;
}

RemoteCall CheckedCall(duckdb::ClientContext& context, const Object& server) {
  if (!duckdb::Settings::Get<duckdb::EnableExternalAccessSetting>(context)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("cannot connect to server \"", server.header.name, "\""),
      ERR_DETAIL("The setting enable_external_access is off."));
  }
  auto call = CallOf(context, server);
  if (call.secrets == SecretsOf::Nobody) {
    CheckServer(server, RoleAccess::Nobody());
  }
  return call;
}

}  // namespace

void ThrowInvalidOption(std::string_view option, std::string_view value,
                        std::string_view hint) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid value for option \"", option, "\": \"", value, "\""),
    ERR_HINT(hint));
}

void ThrowInvalidOption(std::string_view option, std::string_view value,
                        std::span<const std::string_view> choices) {
  ThrowInvalidOption(
    option, value,
    absl::StrCat("Available values: ",
                 absl::AsciiStrToLower(absl::StrJoin(choices, ", ")), "."));
}

bool RemoteState::Unchanged() const {
  absl::MutexLock lock{&mutex};
  return changed.empty();
}

std::unique_ptr<RemoteSink> RemoteSink::Another() {
  SDB_ASSERT(false);
  return nullptr;
}

void RemoteSink::Write(duckdb::DataChunk&) { SDB_ASSERT(false); }

void RemoteSink::Written(duckdb::DataChunk&) { SDB_ASSERT(false); }

RemoteObject RemoteSession::Planned(RemoteCall& call,
                                    const duckdb::SQLStatement&,
                                    const RemotePath&) {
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
                                                 std::span<const uint32_t>,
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

RemoteObject RemoteSession::DescribeQuery(RemoteCall& call, std::string_view,
                                          bool) {
  ThrowRemoteCannot(call.server, "run statements as text");
}

RemoteKeys RemoteSession::KeysFor(RemoteCall&, std::string_view,
                                  std::string_view) {
  return nullptr;
}

RemoteKeys RemoteSession::RenewKeys(RemoteCall&,
                                    const duckdb::KeyValueSecret&) {
  return nullptr;
}

Descriptions::Entry::Entry(const RemoteNameView& name,
                           const duckdb::BoundAtClause* at)
  : name{name},
    at{at ? std::make_unique<const duckdb::BoundAtClause>(*at) : nullptr} {}

AsOf Descriptions::Next() {
  return {.question = ++_questions, .time = absl::Now()};
}

const Descriptions::EntryPtr& Descriptions::EntryFor(
  const RemoteNameView& name, const duckdb::BoundAtClause* at) {
  return *irs::containers::FindOrMake(
    _entries, name, [&] { return std::make_shared<Entry>(name, at); });
}

AsOf Descriptions::Now() {
  absl::MutexLock lock{&_mutex};
  return Next();
}

Described Descriptions::Get(RemoteCall& call, RemoteSession& session,
                            const RemoteNameView& name,
                            const duckdb::BoundAtClause* at,
                            absl::Duration max_staleness) {
  for (;;) {
    EntryPtr entry;
    std::shared_ptr<const RemoteObject> known;
    AsOf asked;
    {
      absl::MutexLock lock{&_mutex};
      const auto& slot = EntryFor(name, at);
      const auto oldest = absl::Now() - max_staleness;
      if (!call.fresh && slot->object && slot->answer.time >= oldest) {
        return {.object = slot->object};
      }
      entry = slot;
      if (call.fresh || !entry->asking.load(std::memory_order_relaxed) ||
          entry->question.time < oldest) {
        entry->asking.store(true, std::memory_order_relaxed);
        asked = entry->question = Next();
        known = entry->object;
      }
    }
    if (asked.question == 0) {
      absl::MutexLock wait{&duckdb::ClientContext::AwaitMutex()};
      call.session.Await(
        [&] { return !entry->asking.load(std::memory_order_acquire); });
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
    auto described = session.Describe(call, name.set, entry->name.path, at);
    absl::MutexLock lock{&_mutex};
    return {
      .object = Keep(*entry, Oldest(asked, session.State().as_of),
                     std::move(described)),
      .asked = true,
    };
  }
}

std::shared_ptr<const RemoteObject> Descriptions::Put(NameSet set,
                                                      const AsOf& as_of,
                                                      RemoteObject object) {
  absl::MutexLock lock{&_mutex};
  const auto entry = EntryFor({.set = set, .path = object.path}, nullptr);
  return Keep(*entry, as_of, std::move(object));
}

std::shared_ptr<const RemoteObject> Descriptions::Last(
  const RemoteNameView& name) {
  absl::MutexLock lock{&_mutex};
  const auto it = _entries.find(name);
  return it == _entries.end() ? nullptr : (*it)->object;
}

void Descriptions::ForEachIn(NameSet set, std::string_view schema,
                             absl::FunctionRef<void(std::string_view)> found) {
  absl::MutexLock lock{&_mutex};
  for (const auto& entry : _entries) {
    if (const auto* name = NameIn(entry->name, set, schema);
        name && entry->object) {
      found(*name);
    }
  }
}

std::shared_ptr<const RemoteObject> Descriptions::Keep(
  Entry& entry, const AsOf& as_of, std::optional<RemoteObject> described) {
  const auto* known = entry.object.get();
  if (described) {
    described->number =
      known && described->version != 0 && described->version == known->version
        ? known->number
        : NextNumber();
  }
  auto object = described
                  ? std::make_shared<const RemoteObject>(std::move(*described))
                  : nullptr;
  const auto it = _entries.find(entry.name);
  if (as_of.question < entry.answer.question || it == _entries.end() ||
      it->get() != &entry) {
    return object;
  }
  if (known) {
    _numbers.erase(known->number);
  }
  entry.answer = as_of;
  entry.object = object;
  if (object) {
    _numbers.insert_or_assign(object->number, *it);
  } else {
    _entries.erase(it);
  }
  return object;
}

std::shared_ptr<const RemoteObject> Descriptions::GetQuery(
  RemoteCall& call, RemoteSession& session, std::string_view text,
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
  auto object = std::make_shared<const RemoteObject>(
    session.DescribeQuery(call, text, in_transaction));
  absl::MutexLock lock{&_mutex};
  if (_forgotten < asked.question) {
    if (_queries.size() == kMaxQueries) {
      _queries.clear();
    }
    _queries.insert_or_assign(text,
                              Query{.object = object, .read_at = asked.time});
  }
  return object;
}

bool Descriptions::Holds(RemoteCall& call, RemoteSession& session,
                         uint64_t number, absl::Duration max_staleness) {
  EntryPtr entry;
  {
    absl::MutexLock lock{&_mutex};
    const auto it = _numbers.find(number);
    if (it == _numbers.end()) {
      return false;
    }
    entry = it->second;
  }
  auto described =
    Get(call, session, entry->name, entry->at.get(), max_staleness);
  if (!described.object || described.object->number != number) {
    return false;
  }
  auto& state = session.State();
  absl::MutexLock lock{&state.mutex};
  state.seen.try_emplace(entry->name, std::move(described));
  return true;
}

void Descriptions::Forget(const RemotePath& path, bool with_types) {
  absl::MutexLock lock{&_mutex};
  const auto now = Next();
  _forgotten = now.question;
  _queries.clear();
  absl::erase_if(
    _entries, [&](const EntryPtr& known) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
      auto& entry = *known;
      if (!IsIn(entry.name.path, path) &&
          !(with_types && entry.name.set == NameSet::Types)) {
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
    }()} {}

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
  auto call = CheckedCall(context, server);
  const auto& kind = SourceKindOf(server);
  const auto secret = SecretFor(call, kind);
  MadeFrom from{
    .server = server.definition,
    .secret = secret ? secret->definition : nullptr,
    .restricted = call.secrets == SecretsOf::Nobody,
  };
  if (!kind.complete) {
    absl::MutexLock lock{&_mutex};
    if (_source && _made_from == from) {
      return _source;
    }
  }
  const auto source = Sources::Get().With(
    kind, SettingsOf(call, kind, secret.get()), from.restricted);
  auto last = source;
  absl::MutexLock lock{&_mutex};
  _source.swap(last);
  std::swap(_made_from, from);
  return source;
}

std::shared_ptr<const InstanceDirectory> RunningServer::DirectoryOf(
  duckdb::ClientContext& context, const Object& server) {
  std::ignore = CheckedCall(context, server);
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
      server.header);
    _loaded_from = server.definition;
  }
  return _directory;
}

void RunningServer::Forget() {
  std::shared_ptr<const InstanceDirectory> directory;
  absl::MutexLock lock{&_mutex};
  directory.swap(_directory);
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

std::optional<RemotePath> DefaultNamespaceOf(duckdb::ClientContext& context,
                                             const Object& server) {
  auto call = CallOf(context, server);
  const auto& kind = SourceKindOf(server);
  const auto secret = SecretFor(call, kind);
  return kind.default_namespace(GivenTo(call, kind, secret.get()).options);
}

const SourceKind* FindSourceKind(std::string_view name) {
  const auto* wrapper = FindWrapper(name);
  return wrapper ? &wrapper->As<WrapperDefinition>().source : nullptr;
}

const SourceOption* FindSourceOption(const SourceKind& kind,
                                     std::string_view name) {
  const auto named = [&](const SourceOption& option) {
    return option.name == name ||
           (!option.alias.empty() && option.alias == name);
  };
  if (const auto it = absl::c_find_if(kind.options, named);
      it != kind.options.end()) {
    return &*it;
  }
  const auto common = CommonOptions();
  const auto it = absl::c_find_if(common, named);
  return it == common.end() ? nullptr : &*it;
}

void SetSourceOption(const SourceKind& kind, Options& options,
                     std::string_view name, duckdb::Value value) {
  const auto& option = GetOption(kind, name);
  if (option.type.id() == duckdb::LogicalTypeId::LIST) {
    const bool is_list = value.type().id() == duckdb::LogicalTypeId::LIST;
    const auto& element =
      is_list ? duckdb::ListType::GetChildType(value.type()) : value.type();
    if (element != duckdb::ListType::GetChildType(option.type) &&
        element.id() != duckdb::LogicalTypeId::SQLNULL) {
      ThrowInvalidOption(option.name, value.ToString());
    }
    if (!is_list) {
      value = duckdb::Value::LIST({std::move(value)});
    }
  }
  auto converted = value.DefaultTryCastAs(option.type);
  int64_t micros = 0;
  if (!converted || (option.type.id() == duckdb::LogicalTypeId::INTERVAL &&
                     (!duckdb::Interval::TryGetMicro(
                        converted->GetValue<duckdb::interval_t>(), micros) ||
                      micros < 0))) {
    ThrowInvalidOption(option.name, value.ToString());
  }
  options.insert_or_assign(std::string{option.name}, std::move(*converted));
}

std::shared_ptr<ServerDefinition> AttachedServer(duckdb::ClientContext& context,
                                                 std::string_view attached,
                                                 Options options) {
  const Object* wrapper = nullptr;
  if (const auto it = options.find("type"); it != options.end()) {
    const auto type = it->second.ToString();
    wrapper = FindWrapper(type);
    if (!wrapper) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("foreign-data wrapper \"", type, "_fdw\" does not exist"));
    }
    options.erase(it);
  } else if (const auto colon = attached.find(':');
             colon != std::string_view::npos) {
    wrapper = FindWrapper(attached.substr(0, colon));
    if (wrapper && !attached.substr(colon + 1).starts_with("//")) {
      attached.remove_prefix(colon + 1);
    }
  }
  if (!wrapper) {
    if (attached.empty() || attached == ":memory:") {
      return nullptr;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("cannot tell what \"", attached, "\" is"),
      ERR_HINT("Add its type, for example (TYPE postgres) or (TYPE serenedb) "
               "for the directory of another instance."));
  }
  auto server = std::make_shared<ServerDefinition>();
  server->wrapper = wrapper->header.oid;
  const auto add = [&](Options&& given) {
    for (auto& [name, value] : given) {
      AddServerOption(context, SecretsOf::Session, *server, name,
                      std::move(value));
    }
  };
  add(std::move(options));
  add(wrapper->As<WrapperDefinition>().source.parse(attached));
  return server;
}

bool HasServerOption(const ServerDefinition& server, std::string_view name) {
  if (name == kSecret) {
    return server.secret != 0;
  }
  const auto* option = FindSourceOption(SourceKindOf(server), name);
  return option && server.options.contains(option->name);
}

void AddServerOption(duckdb::ClientContext& context, SecretsOf secrets,
                     ServerDefinition& server, std::string_view name,
                     duckdb::Value value) {
  if (HasServerOption(server, name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                    ERR_MSG("option \"", name, "\" provided more than once"));
  }
  SetServerOption(context, secrets, server, name, std::move(value));
}

void SetServerOption(duckdb::ClientContext& context, SecretsOf secrets,
                     ServerDefinition& server, std::string_view name,
                     duckdb::Value value) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("option \"", name, "\" must not be null"));
  }
  const auto& kind = SourceKindOf(server);
  if (name == kSecret && !kind.secret_type.empty()) {
    if (secrets == SecretsOf::InstanceOnly &&
        !ConnectionContext::Get(context).Role().superuser) {
      ThrowForSuperusers(kSecret);
    }
    server.secret =
      GetSecretByName(context, secrets, value.ToString())->header.oid;
    return;
  }
  SetSourceOption(kind, server.options, name, std::move(value));
}

void DropServerOption(ServerDefinition& server, std::string_view name) {
  if (name == kSecret) {
    server.secret = 0;
    return;
  }
  server.options.erase(GetOption(SourceKindOf(server), name).name);
}

bool IsPassword(const ServerDefinition& server, std::string_view option) {
  const auto* found = FindSourceOption(SourceKindOf(server), option);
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
  if (definition.secret != 0) {
    ThrowForSuperusers(kSecret);
  }
  bool password = false;
  for (const auto& [name, value] : definition.options) {
    const auto& option = GetOption(kind, name);
    if (!option.any_owner) {
      ThrowForSuperusers(name);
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
                                           const Object& server,
                                           bool read_only) {
  auto call = CallOf(context, server);
  auto source = server.RunningAs<RunningServer>().SourceOf(context, server);
  read_only |= IsReadOnly(server.As<ServerDefinition>());
  auto session = source->Begin(call, read_only);
  auto& state = session->State();
  state.server = &server;
  state.source = std::move(source);
  state.commit = SourceKindOf(server).commit;
  state.read_only = read_only;
  return session;
}

void CommitRemote(duckdb::ClientContext& context, RemoteSession& session) {
  auto& state = session.State();
  auto call = CallOf(context, *state.server);
  absl::Cleanup failed = [&] { state.source->Known().Forget({}); };
  if (session.Commit(call) == CommitResult::Unknown) {
    ThrowNotConfirmed(*state.server, "commit");
  }
  std::move(failed).Cancel();
  ForgetChanged(state);
}

void RollbackRemote(RemoteSession& session) noexcept {
  session.Rollback();
  ForgetChanged(session.State());
}

void ChangeRemote(duckdb::ClientContext& context, const Object& server,
                  const duckdb::SQLStatement& statement,
                  const RemotePath& target) {
  auto& session =
    ConnectionContext::Get(context).Transaction().Remote(context, server);
  RequireWritable(session);
  const absl::Cleanup changed = [&] { RemoteChanged(session, target); };
  auto call = CallOf(context, server);
  session.Change(call, statement, target);
}

void RemoteChanged(RemoteSession& session, const RemotePath& path) {
  auto& state = session.State();
  absl::MutexLock lock{&state.mutex};
  ForgetSeen(state, [&](const Described& described) {
    return IsIn(described.object->path, path);
  });
  absl::erase_if(state.listed, [&](const auto& list) {
    const auto& parent = list.first.path;
    return IsIn(parent, path) ||
           (parent.size() + 1 == path.size() && IsIn(path, parent));
  });
  if (state.commit == CommitKind::None) {
    state.source->Known().Forget(path);
  } else if (!absl::c_linear_search(state.changed, path)) {
    state.changed.push_back(path);
  }
}

void ForgetRemote(duckdb::ClientContext& context, Source& source,
                  const RemoteObject& object) noexcept {
  ConnectionContext::Get(context).OutdatePlan();
  if (object.path.empty()) {
    source.Known().ForgetQuery(object.text);
  } else {
    source.Known().Forget(object.path, true);
  }
}

void RequireWritable(const RemoteSession& session) {
  const auto& state = session.State();
  if (state.read_only) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("server \"", state.server->header.name, "\" is read-only"));
  }
}

RemoteCall CallOf(duckdb::ClientContext& context, const Object& server) {
  return {
    .session = context,
    .server = server,
    .secrets = SecretsFor(context, server),
  };
}

const std::shared_ptr<const RemoteObject>& DescribeRemote(
  duckdb::ClientContext& context, const Object& server, const RemotePath& path,
  const duckdb::BoundAtClause* at, NameSet set, bool fresh) {
  static const absl::NoDestructor<std::shared_ptr<const RemoteObject>> kNone;
  const auto* found = FindDescribed(context, server, path, at, set, fresh);
  return found ? found->object : *kNone;
}

const std::shared_ptr<const RemoteObject>& GetRemote(
  duckdb::ClientContext& context, const Object& server,
  const RemotePath& path) {
  const auto& object = DescribeRemote(context, server, path, nullptr);
  if (!object) {
    THROW_SQL_ERROR_FROM_DATA(
      NameMissing(NameSet::Relations, absl::StrJoin(path, ".")));
  }
  return object;
}

const Object* FindRemoteObject(duckdb::ClientContext& context,
                               const Object& server, const RemotePath& path,
                               NameSet set) {
  auto* found = FindDescribed(context, server, path, nullptr, set, false);
  if (!found) {
    return nullptr;
  }
  auto& state = ConnectionContext::Get(context)
                  .Transaction()
                  .Remote(context, server)
                  .State();
  absl::MutexLock lock{&state.mutex};
  if (!found->as_object) {
    found->as_object = AsObject(server, *found->object, set);
  }
  return found->as_object.get();
}

bool SpellRemote(duckdb::ClientContext& context, const Object& server,
                 NameSet set, RemotePath& path) {
  auto& session =
    ConnectionContext::Get(context).Transaction().Remote(context, server);
  const auto spell = [&](std::string& part, const RemoteList& known,
                         NameSet set) {
    const auto match = duckdb::FindName(
      known, part, [&](const auto& object) -> std::string_view {
        return SetOf(*object) == set ? object->path.back() : std::string_view{};
      });
    if (match) {
      part = std::string{match.name};
    }
    return match.found;
  };
  const RemotePath root;
  if (!spell(path.front(), *ListOnce(context, server, session, root),
             NameSet::Relations)) {
    return false;
  }
  return path.size() == 1 ||
         spell(path.back(),
               ListAgain(context, server, session, {path.front()}, path.back()),
               set);
}

void ListRemote(
  duckdb::ClientContext& context, const Object& server,
  const RemotePath& parent,
  absl::FunctionRef<void(std::shared_ptr<const RemoteObject>)> found) {
  auto& session =
    ConnectionContext::Get(context).Transaction().Remote(context, server);
  const auto list = ListOnce(context, server, session, parent);
  for (const auto& object : *list) {
    auto last = LastDescribed(session.State(),
                              {.set = SetOf(*object), .path = object->path});
    found(last ? std::move(last) : object);
  }
}

void ForEachKnownRemote(const RemoteState& state, NameSet set,
                        std::string_view schema,
                        absl::FunctionRef<void(std::string_view)> found) {
  if (state.Unchanged()) {
    state.source->Known().ForEachIn(set, schema, found);
    return;
  }
  absl::MutexLock lock{&state.mutex};
  for (const auto& [seen, _] : state.seen) {
    if (const auto* name = NameIn(seen, set, schema)) {
      found(*name);
    }
  }
}

std::shared_ptr<const RemoteObject> DescribeRemoteQuery(
  duckdb::ClientContext& context, const Object& server, std::string_view text,
  bool in_transaction) {
  auto& session =
    ConnectionContext::Get(context).Transaction().Remote(context, server);
  auto& state = session.State();
  auto call = CallOf(context, server);
  return state.Unchanged()
           ? state.source->Known().GetQuery(call, session, text, in_transaction,
                                            MaxStalenessOf(server))
           : std::make_shared<const RemoteObject>(
               session.DescribeQuery(call, text, in_transaction));
}

bool HoldsRemote(duckdb::ClientContext& context, const Object& server,
                 uint64_t number) {
  auto& session =
    ConnectionContext::Get(context).Transaction().Remote(context, server);
  auto& state = session.State();
  {
    absl::MutexLock lock{&state.mutex};
    if (absl::c_any_of(state.seen, [&](const auto& named) {
          return named.second.object->number == number;
        })) {
      return true;
    }
    if (!state.changed.empty()) {
      return false;
    }
  }
  auto call = CallOf(context, server);
  return state.source->Known().Holds(call, session, number,
                                     MaxStalenessOf(server));
}

bool AskRemoteAgain(RemoteSession& session) {
  auto& state = session.State();
  absl::MutexLock lock{&state.mutex};
  return ForgetSeen(state, [&](const Described& described) {
    if (!described.asked) {
      state.source->Known().Forget(described.object->path);
    }
    return !described.asked;
  });
}

FoundKeys FindRemoteKeys(duckdb::ClientContext& context, std::string_view type,
                         std::string_view path) {
  if (!Sources::Get().Any() ||
      !ConnectionContext::Get(context).Session().HasTransaction()) {
    return {};
  }
  absl::InlinedVector<RemoteSession*, 4> sessions;
  ConnectionContext::Get(context).Transaction().ForEachRemote(
    [&](RemoteSession& session) { sessions.push_back(&session); });
  for (auto* session : sessions) {
    const auto& server = *session->State().server;
    auto call = CallOf(context, server);
    if (auto keys = session->KeysFor(call, type, path)) {
      return {
        .server = server.header.oid,
        .keys = RenewInTime(std::move(keys),
                            [&](const duckdb::KeyValueSecret& seen) {
                              return RenewKeys(call, *session, seen);
                            }),
      };
    }
  }
  return {};
}

RemoteKeys RenewRemoteKeys(duckdb::ClientContext& context, Oid server,
                           const duckdb::KeyValueSecret& seen) {
  RemoteSession* holder = nullptr;
  ConnectionContext::Get(context).Transaction().ForEachRemote(
    [&](RemoteSession& session) {
      if (session.State().server->header.oid == server) {
        holder = &session;
      }
    });
  if (!holder) {
    return nullptr;
  }
  auto call = CallOf(context, *holder->State().server);
  return RenewKeys(call, *holder, seen);
}

irs::pg::SqlErrorData NameExists(NameSet set, std::string_view name) {
  const auto code = [&] {
    switch (set) {
      case NameSet::Relations:
        return ERRCODE_DUPLICATE_TABLE;
      case NameSet::Schemas:
        return ERRCODE_DUPLICATE_SCHEMA;
      default:
        return ERRCODE_DUPLICATE_OBJECT;
    }
  }();
  return SQL_ERROR_DATA(ERR_CODE(code),
                        ERR_MSG(NounOf(set), " \"", name, "\" already exists"));
}

irs::pg::SqlErrorData NameMissing(NameSet set, std::string_view name) {
  return SQL_ERROR_DATA(ERR_CODE(MissingCodeOf(set)),
                        ERR_MSG(NounOf(set), " \"", name, "\" does not exist"));
}

void SkipOrThrow(duckdb::ClientContext& context, bool skips,
                 irs::pg::SqlErrorData problem) {
  if (!skips) {
    THROW_SQL_ERROR_FROM_DATA(std::move(problem));
  }
  problem.errcode = ERRCODE_SUCCESSFUL_COMPLETION;
  problem.errmsg += ", skipping";
  context.AddNotice(std::move(problem));
}

void ThrowNotEmpty(std::string_view schema, std::string_view hint) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                  ERR_MSG("cannot drop schema ", schema,
                          " because other objects depend on it"),
                  ERR_HINT(hint));
}

bool MadeRemoteFile(duckdb::ClientContext& context, std::string_view path) {
  if (!Sources::Get().Any() ||
      !ConnectionContext::Get(context).Session().HasTransaction()) {
    return false;
  }
  bool made = false;
  ConnectionContext::Get(context).Transaction().ForEachRemote(
    [&](const RemoteSession& session) {
      made = made || session.MadeFile(path);
    });
  return made;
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

void ThrowNotConfirmed(const Object& server, std::string_view what) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
    ERR_MSG("server \"", server.header.name, "\" did not confirm the ", what),
    ERR_HINT("The changes may be there or not. Check the data "
             "before you make them again."));
}

void ThrowRemoteCannot(const Object& server, std::string_view what) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("cannot ", what, " on server \"", server.header.name, "\""),
    ERR_DETAIL("Foreign-data wrapper ", SourceKindOf(server).name,
               "_fdw does not support this."));
}

}  // namespace sdb::catalog
