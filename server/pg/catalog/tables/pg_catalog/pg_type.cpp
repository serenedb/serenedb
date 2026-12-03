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

#include <duckdb/catalog/catalog_entry/table_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/type_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/view_catalog_entry.hpp>
#include <type_traits>

#include "pg/catalog/builtin/builtin.h"
#include "pg/catalog/functions/pg_catalog/regproc.h"
#include "pg/catalog/tables/tables.h"
#include "pg/catalog/utils/lookup.h"
#include "pg/types/mapping.h"

namespace sdb::pg {
namespace {

constexpr duckdb::CatalogType kTypes[] = {
  duckdb::CatalogType::TYPE_ENTRY,
  duckdb::CatalogType::TABLE_ENTRY,
  duckdb::CatalogType::VIEW_ENTRY,
};

constexpr SystemKindTypes kTypeKinds[] = {
  {'b', kTypes},
  {'c', kTypes},
  {'d', kTypeTypes},
  {'e', kTypeTypes},
};

constexpr SystemIndex kIndexes[] = {
  {kPgTypeSql["oid"], SystemLookup::Object},
  {kPgTypeSql["typname"], SystemLookup::Object},
  {kPgTypeSql["typnamespace"], SystemLookup::Namespace},
  {kPgTypeSql["typtype"], SystemLookup::Kind, kTypeKinds},
  {kPgTypeSql["typrelid"], SystemLookup::Object},
  {kPgTypeSql["typelem"], SystemLookup::Object},
};

SystemRows<BuiltinType> LoadBuiltinTypes(SystemScan&) { return BuiltinTypes(); }

void FindNamed(const SystemRows<BuiltinType>&, const SystemFilter& filter,
               std::vector<const BuiltinType*>& picked) {
  for (const auto& name : *filter.texts.keys) {
    for (const auto& schema : kSystemNamespaces) {
      if (const auto* type = FindBuiltinType(schema.oid, name)) {
        picked.emplace_back(type);
      }
    }
  }
}

constexpr ArrayKey<BuiltinType> kBuiltinKeys[] = {
  {kPgTypeSql["oid"], SortedBy<BuiltinType, &BuiltinType::oid>},
  {kPgTypeSql["typname"], FindNamed},
};

constexpr SystemFact kBuiltinFacts[] = {
  {kPgTypeSql["typnamespace"], kPgCatalogSchema, kPgCatalogSchema},
  {kPgTypeSql["typnamespace"], kPgInformationSchema, kPgInformationSchema},
  {kPgTypeSql["oid"], 0, kMaxSystem - 1},
};

const BuiltinType kComposite = *FindBuiltinRowType(kPgClassTable);
constexpr BuiltinType kArray = *FindByOid(kBuiltinTypes, kInt4Array);
constexpr BuiltinType kDomain = *FindByOid(kBuiltinTypes, kCardinalNumber);
constexpr BuiltinType kEnum{.len = 4,
                            .byval = true,
                            .type = 'e',
                            .category = 'E',
                            .input = static_cast<int32_t>(kEnumIn),
                            .output = static_cast<int32_t>(kEnumOut),
                            .receive = static_cast<int32_t>(kEnumRecv),
                            .send = static_cast<int32_t>(kEnumSend),
                            .align = 'i',
                            .storage = 'p'};

consteval auto TypeColumns(auto base, auto align) {
  return std::tuple{
    Col<"typtype">([=](const auto& row) { return base(row).type; }),
    Col<"typlen">([=](const auto& row) { return base(row).len; }),
    Col<"typbyval">([=](const auto& row) { return base(row).byval; }),
    Col<"typcategory">([=](const auto& row) { return base(row).category; }),
    Col<"typsubscript">([=](const auto& row) { return base(row).subscript; }),
    Col<"typinput">([=](const auto& row) { return base(row).input; }),
    Col<"typoutput">([=](const auto& row) { return base(row).output; }),
    Col<"typreceive">([=](const auto& row) { return base(row).receive; }),
    Col<"typsend">([=](const auto& row) { return base(row).send; }),
    Col<"typanalyze">([=](const auto& row) { return base(row).analyze; }),
    Col<"typalign">([=](const auto& row) { return align(row); }),
    Col<"typstorage">([=](const auto& row) { return base(row).storage; })};
}

class UserType {
 public:
  explicit UserType(const duckdb::TypeCatalogEntry& entry) : _entry{entry} {}

  const duckdb::TypeCatalogEntry& Entry() const noexcept { return _entry; }

  const ColumnType& Base() const {
    if (!_base) {
      _base = DescribeColumnType(_entry.user_type);
    }
    return *_base;
  }

  uint32_t BaseTypeOid() const {
    // TODO: once domains and alias types are handled as one kind of type
    // over a base type, this branch goes away
    if (!_entry.IsDomain()) {
      return StorageTypeOid(_entry.user_type);
    }
    // a domain over a domain names it; otherwise its base is the type under it
    if (const auto base = _entry.domain_info->base_domain_oid) {
      return static_cast<uint32_t>(base);
    }
    return CatalogTypeOid(
      duckdb::TypeCatalogEntry::WithoutDomain(_entry.user_type));
  }

  const BuiltinType& Builtin() const {
    if (!_builtin) {
      const auto id = _entry.user_type.id();
      if (id == duckdb::LogicalTypeId::ENUM) {
        _builtin = &kEnum;
      } else if (duckdb::StructType::IsStruct(id)) {
        _builtin = &kComposite;
      } else {
        const auto* builtin = FindBuiltinType(StorageTypeOid(_entry.user_type));
        _builtin = builtin ? builtin : &kNoBuiltin;
      }
    }
    return *_builtin;
  }

 private:
  static constexpr BuiltinType kNoBuiltin{.category = 'U'};

  const duckdb::TypeCatalogEntry& _entry;
  mutable std::optional<ColumnType> _base;
  mutable const BuiltinType* _builtin = nullptr;
};

struct ArrayType {
  const duckdb::CatalogEntry& owner;
  duckdb::idx_t element;
  char align;
  const UserType* domain;
  ArrayTypeNames& names;

  char Align() const { return domain ? domain->Base().align : align; }
};

constexpr std::tuple kUserTypeColumns{
  Col<"oid">([](const auto& row) { return row.Entry().oid; }),
  Col<"typname">(
    [](const auto& row) -> const auto& { return row.Entry().name; }),
  Col<"typnamespace">(
    [](const auto& row) { return row.Entry().ParentSchemaOid(); }),
  Col<"typowner">(
    [](const auto& row) { return row.Entry().permissions.owner; }),
  Col<"typarray">(
    [](const auto& row) { return TypeArrayOid(row.Entry().oid); }),
  Col<"typacl">([](const auto& row) -> const auto& {
    return row.Entry().permissions.acl;
  })};

constexpr std::tuple kTypeTraits{
  Col<"typisdefined">([](const auto&) { return true; }),
  Col<"typdelim">([](const auto&) { return ','; })};

auto Visible(duckdb::idx_t oid) {
  return [oid](const Session& session) {
    return TypeIsVisible(session, oid).value_or(false);
  };
}

class PgType final : public SystemTableScan<kPgTypeSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10000;

  static constexpr std::tuple kSources{
    ArraySource<BuiltinType>{&LoadBuiltinTypes, kBuiltinKeys, kBuiltinFacts},
    CatalogSource{kTypes, SystemSchemas::Skip, kIndexes}};

  static constexpr SystemVisibility kVisibility{kSql["oid"],
                                                "pg_type_is_visible"};

  static constexpr auto kBuiltinType = Shape<kSql, const BuiltinType>(
    Col<"oid">(&BuiltinType::oid), Col<"typname">(&BuiltinType::name),
    Col<"typnamespace">(&BuiltinType::nsp),
    Col<"typowner">([](const auto&) { return kRootUser; }),
    TypeColumns([](const auto& type) -> const BuiltinType& { return type; },
                [](const auto& type) { return type.align; }),
    Col<"typispreferred">(&BuiltinType::preferred),
    Col<"typisdefined">([](const auto&) { return true; }),
    Col<"typdelim">(&BuiltinType::delim), Col<"typelem">(&BuiltinType::elem),
    Col<"typarray">(&BuiltinType::array), Col<"typmodin">(&BuiltinType::modin),
    Col<"typmodout">(&BuiltinType::modout),
    Col<"typbasetype">(&BuiltinType::basetype),
    Col<"typcollation">(&BuiltinType::collation),
    Col<"typrelid">(&BuiltinType::relid),
    Col<"typtypmod">(&BuiltinType::typmod),
    Col<"typnotnull">(&BuiltinType::notnull),
    Col<"typdefault">(
      [](const auto& type) { return NonEmpty(type.default_text); }));

  static constexpr auto kEnumType = Shape<kSql, const UserType>(
    kUserTypeColumns, kTypeTraits,
    TypeColumns([](const auto&) -> const BuiltinType& { return kEnum; },
                [](const auto&) { return kEnum.align; }),
    Col<"typtypmod">([](const auto&) { return -1; }));

  static constexpr auto kStructType = Shape<kSql, const UserType>(
    kUserTypeColumns, kTypeTraits,
    TypeColumns([](const auto&) -> const BuiltinType& { return kComposite; },
                [](const auto&) { return kComposite.align; }),
    Col<"typrelid">([](const auto& row) { return row.Entry().oid; }),
    Col<"typtypmod">([](const auto&) { return -1; }));

  static constexpr auto kDomainType = Shape<kSql, const UserType>(
    kUserTypeColumns, kTypeTraits,
    Col<"typlen">([](const auto& row) { return row.Base().len; }),
    Col<"typbyval">([](const auto& row) { return row.Base().byval; }),
    Col<"typtype">([](const auto&) { return kDomain.type; }),
    Col<"typcategory">([](const auto& row) { return row.Builtin().category; }),
    Col<"typinput">([](const auto&) { return kDomain.input; }),
    Col<"typoutput">([](const auto& row) { return row.Builtin().output; }),
    Col<"typreceive">([](const auto&) { return kDomain.receive; }),
    Col<"typsend">([](const auto& row) { return row.Builtin().send; }),
    Col<"typanalyze">([](const auto& row) { return row.Builtin().analyze; }),
    Col<"typalign">([](const auto& row) { return row.Base().align; }),
    Col<"typstorage">([](const auto& row) { return row.Base().storage; }),
    Col<"typbasetype">([](const auto& row) { return row.BaseTypeOid(); }),
    Col<"typtypmod">([](const auto& row) { return row.Base().typmod; }),
    Col<"typndims">([](const auto& row) { return row.Base().ndims; }),
    Col<"typcollation">([](const auto& row) { return row.Base().collation; }),
    Col<"typnotnull">([](const auto& row) {
      const auto& domain = row.Entry().domain_info;
      return domain && domain->IsNotNull();
    }),
    Col<"typdefault">([](const auto& row) -> std::optional<std::string> {
      const auto& domain = row.Entry().domain_info;
      if (!domain || !domain->default_value) {
        return std::nullopt;
      }
      return domain->default_value->ToString();
    }));

  static constexpr auto kRowType = Shape<kSql, const duckdb::CatalogEntry>(
    Col<"oid">([](const auto& relation) { return RowTypeOid(relation); }),
    Col<"typname">(&duckdb::CatalogEntry::name),
    Col<"typnamespace">(&duckdb::CatalogEntry::ParentSchemaOid),
    Col<"typowner">(
      [](const auto& relation) { return relation.permissions.owner; }),
    Col<"typarray">(
      [](const auto& relation) { return TypeArrayOid(RowTypeOid(relation)); }),
    TypeColumns([](const auto&) -> const BuiltinType& { return kComposite; },
                [](const auto&) { return kComposite.align; }),
    kTypeTraits, Col<"typrelid">(&duckdb::CatalogEntry::oid),
    Col<"typtypmod">([](const auto&) { return -1; }));

  static constexpr auto kArrayType = Shape<kSql, const ArrayType>(
    Col<"oid">([](const auto& row) { return TypeArrayOid(row.element); }),
    Col<"typnamespace">(
      [](const auto& row) { return row.owner.ParentSchemaOid(); }),
    Col<"typowner">(
      [](const auto& row) { return row.owner.permissions.owner; }),
    TypeColumns([](const auto&) -> const BuiltinType& { return kArray; },
                [](const auto& row) { return row.Align() == 'd' ? 'd' : 'i'; }),
    kTypeTraits, Col<"typtypmod">([](const auto&) { return -1; }),
    Col<"typelem">(&ArrayType::element),
    Col<"typname">([](const auto& row) { return row.names.Of(row.owner); }));

  static constexpr SystemTypeShape kTypeShapes[] = {
    {duckdb::CatalogType::TYPE_ENTRY, SystemShapeOf<kEnumType>::kProvided},
    {duckdb::CatalogType::TYPE_ENTRY, SystemShapeOf<kStructType>::kProvided},
    {duckdb::CatalogType::TYPE_ENTRY, SystemShapeOf<kDomainType>::kProvided},
    {duckdb::CatalogType::TYPE_ENTRY, SystemShapeOf<kArrayType>::kProvided},
    {duckdb::CatalogType::TABLE_ENTRY, SystemShapeOf<kRowType>::kProvided},
    {duckdb::CatalogType::TABLE_ENTRY, SystemShapeOf<kArrayType>::kProvided},
    {duckdb::CatalogType::VIEW_ENTRY, SystemShapeOf<kRowType>::kProvided},
    {duckdb::CatalogType::VIEW_ENTRY, SystemShapeOf<kArrayType>::kProvided},
  };

  void Row(const BuiltinType& type) {
    Emit<kBuiltinType>(type, Visible(type.oid));
  }

  void Row(const duckdb::TypeCatalogEntry& entry) {
    const UserType type{entry};
    const auto id = entry.user_type.id();
    const auto array = Visible(TypeArrayOid(entry.oid));
    // TODO: once domains and alias types are handled as one kind of type
    // over a base type, this condition becomes a check for that kind
    if (entry.IsDomain() || (id != duckdb::LogicalTypeId::ENUM &&
                             !duckdb::StructType::IsStruct(id))) {
      Emit<kDomainType>(type, Visible(entry.oid));
      Emit<kArrayType>({entry, entry.oid, char{}, &type, _arrays}, array);
    } else if (id == duckdb::LogicalTypeId::ENUM) {
      Emit<kEnumType>(type, Visible(entry.oid));
      Emit<kArrayType>({entry, entry.oid, 'i', nullptr, _arrays}, array);
    } else {
      Emit<kStructType>(type, Visible(entry.oid));
      Emit<kArrayType>({entry, entry.oid, kComposite.align, nullptr, _arrays},
                       array);
    }
  }

  template<typename Relation>
    requires std::is_same_v<Relation, duckdb::TableCatalogEntry> ||
             std::is_same_v<Relation, duckdb::ViewCatalogEntry>
  void Row(const Relation& relation) {
    const auto oid = relation.row_type_oid;
    SDB_ASSERT(oid != kInvalidOid);
    Emit<kRowType>(relation, Visible(oid));
    Emit<kArrayType>({relation, oid, kComposite.align, nullptr, _arrays},
                     Visible(TypeArrayOid(oid)));
  }

 private:
  ArrayTypeNames _arrays{*this};
};

}  // namespace

SystemTable gPgType = SystemTableOf<PgType>();

}  // namespace sdb::pg
