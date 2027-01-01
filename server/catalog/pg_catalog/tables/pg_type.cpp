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

#include <optional>
#include <string>

#include "server/catalog/definition/print.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/builtin.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/types.hpp"
#include "server/catalog/types/mapping.hpp"

using irs::pg::BuiltinType;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr Kind kWithType[] = {Kind::Type, Kind::Table, Kind::View};

constexpr SystemKinds kTypeKinds[] = {
  {'b', kWithType},
  {'c', kWithType},
  {'d', kTypes},
  {'e', kTypes},
};

constexpr SystemIndex kIndexes[] = {
  {kPgTypeSql["oid"], SystemLookup::Object},
  {kPgTypeSql["typname"], SystemLookup::Object},
  {kPgTypeSql["typnamespace"], SystemLookup::Namespace},
  {kPgTypeSql["typtype"], SystemLookup::Kind, kTypeKinds},
  {kPgTypeSql["typrelid"], SystemLookup::Object},
  {kPgTypeSql["typelem"], SystemLookup::Object},
};

SystemRows<BuiltinType> LoadBuiltinTypes(duckdb::ClientContext&) {
  return BuiltinTypes();
}

void FindNamed(const SystemRows<BuiltinType>&, const SystemFilter& filter,
               std::vector<const BuiltinType*>& picked) {
  for (const auto& name : *filter.texts.keys) {
    for (const auto& schema : irs::pg::kSystemNamespaces) {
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
  {kPgTypeSql["typnamespace"], irs::pg::kPgCatalogSchema,
   irs::pg::kPgCatalogSchema},
  {kPgTypeSql["typnamespace"], irs::pg::kPgInformationSchema,
   irs::pg::kPgInformationSchema},
  {kPgTypeSql["oid"], 0, irs::pg::kMaxSystem - 1},
};

const BuiltinType kComposite = *FindBuiltinRowType(kPgClassTable);
constexpr BuiltinType kArray =
  *FindByOid(irs::pg::kBuiltinTypes, irs::pg::kInt4Array);
constexpr BuiltinType kDomain =
  *FindByOid(irs::pg::kBuiltinTypes, irs::pg::kCardinalNumber);
constexpr BuiltinType kEnum{.len = 4,
                            .byval = true,
                            .type = 'e',
                            .category = 'E',
                            .input = static_cast<int32_t>(irs::pg::kEnumIn),
                            .output = static_cast<int32_t>(irs::pg::kEnumOut),
                            .receive = static_cast<int32_t>(irs::pg::kEnumRecv),
                            .send = static_cast<int32_t>(irs::pg::kEnumSend),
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

class DomainRow {
 public:
  explicit DomainRow(const Object& object)
    : object{object}, type{object.As<catalog::TypeDefinition>()} {}

  const ColumnType& Base() const {
    if (!_base) {
      _base = DescribeColumnType(type.type);
    }
    return *_base;
  }

  const BuiltinType& Builtin() const {
    if (!_builtin) {
      const auto base = type.type.Base();
      const bool is_builtin = base.Oid() != 0 && catalog::IsBuiltin(base.Oid());
      if (base.id() == duckdb::LogicalTypeId::ENUM) {
        _builtin = &kEnum;
      } else if (!is_builtin && duckdb::StructType::IsStruct(base)) {
        _builtin = &kComposite;
      } else {
        const auto* builtin =
          FindBuiltinType(irs::pg::CatalogTypeOid(base.WithBases()));
        _builtin = builtin ? builtin : &kNoBuiltin;
      }
    }
    return *_builtin;
  }

  const Object& object;
  const catalog::TypeDefinition& type;

 private:
  static constexpr BuiltinType kNoBuiltin{.category = 'U'};

  mutable std::optional<ColumnType> _base;
  mutable const BuiltinType* _builtin = nullptr;
};

struct ArrayRow {
  const Object& owner;
  char align;
  const DomainRow* domain;
  ArrayTypeNames& names;

  char Align() const { return domain ? domain->Base().align : align; }
};

constexpr std::tuple kTypeTraits{
  Col<"typisdefined">(kAlways<true>),
  Col<"typdelim">(kAlways<','>),
};

consteval auto OwnColumns(auto object) {
  return std::tuple{
    Col<"oid">([=](const auto& row) { return object(row).header.oid; }),
    Col<"typname">([=](const auto& row) { return kName(object(row)); }),
    Col<"typnamespace">([=](const auto& row, SystemScan& scan) {
      return scan.SchemaOf(object(row));
    }),
    Col<"typowner">([=](const auto& row, SystemScan& scan) {
      return scan.OwnerOf(object(row));
    }),
    Col<"typarray">([=](const auto& row) { return ArrayTypeOf(object(row)); }),
    Col<"typacl">([=](const auto& row, SystemScan& scan) {
      return scan.AclOf(object(row));
    })};
}

auto Visible(auto oid) {
  return [=](const Session& session) {
    return TypeIsVisible(session, oid()).value_or(false);
  };
}

class PgType final : public SystemTableScan<kPgTypeSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10000;

  static constexpr std::tuple kSources{
    ArraySource<BuiltinType>{&LoadBuiltinTypes, kBuiltinKeys, kBuiltinFacts},
    CatalogSource{
      .scope = SystemScope::Schemas,
      .kinds = kWithType,
      .indexes = kIndexes,
      .of_all_sessions = true,
    }};

  static constexpr SystemVisibility kVisibility{kSql["oid"],
                                                "pg_type_is_visible"};

  static constexpr auto kBuiltinType = Shape<kSql, const BuiltinType>(
    Col<"oid">(&BuiltinType::oid), Col<"typname">(&BuiltinType::name),
    Col<"typnamespace">(&BuiltinType::nsp),
    Col<"typowner">(kAlways<catalog::kBootstrapRole>),
    TypeColumns([](const auto& type) -> const BuiltinType& { return type; },
                [](const auto& type) { return type.align; }),
    Col<"typispreferred">(&BuiltinType::preferred),
    Col<"typisdefined">(kAlways<true>), Col<"typdelim">(&BuiltinType::delim),
    Col<"typelem">(&BuiltinType::elem), Col<"typarray">(&BuiltinType::array),
    Col<"typmodin">(&BuiltinType::modin),
    Col<"typmodout">(&BuiltinType::modout),
    Col<"typbasetype">(&BuiltinType::basetype),
    Col<"typcollation">(&BuiltinType::collation),
    Col<"typrelid">(&BuiltinType::relid),
    Col<"typtypmod">(&BuiltinType::typmod),
    Col<"typnotnull">(&BuiltinType::notnull),
    Col<"typdefault">(
      [](const auto& type) { return NonEmpty(type.default_text); }));

  static constexpr auto kOwnColumns =
    OwnColumns([](const Object& object) -> const Object& { return object; });

  static constexpr auto kEnumType = Shape<kSql, const Object>(
    kOwnColumns, kTypeTraits,
    TypeColumns([](const auto&) -> const BuiltinType& { return kEnum; },
                [](const auto&) { return kEnum.align; }),
    Col<"typtypmod">(kAlways<-1>));

  static constexpr auto kStructType = Shape<kSql, const Object>(
    kOwnColumns, kTypeTraits,
    TypeColumns([](const auto&) -> const BuiltinType& { return kComposite; },
                [](const auto&) { return kComposite.align; }),
    Col<"typrelid">(kOid), Col<"typtypmod">(kAlways<-1>));

  static constexpr auto kDomainType = Shape<kSql, const DomainRow>(
    OwnColumns(
      [](const DomainRow& row) -> const Object& { return row.object; }),
    kTypeTraits, Col<"typlen">([](const auto& row) { return row.Base().len; }),
    Col<"typbyval">([](const auto& row) { return row.Base().byval; }),
    Col<"typtype">(kAlways<kDomain.type>),
    Col<"typcategory">([](const auto& row) { return row.Builtin().category; }),
    Col<"typinput">(kAlways<kDomain.input>),
    Col<"typoutput">([](const auto& row) { return row.Builtin().output; }),
    Col<"typreceive">(kAlways<kDomain.receive>),
    Col<"typsend">([](const auto& row) { return row.Builtin().send; }),
    Col<"typanalyze">([](const auto& row) { return row.Builtin().analyze; }),
    Col<"typalign">([](const auto& row) { return row.Base().align; }),
    Col<"typstorage">([](const auto& row) { return row.Base().storage; }),
    Col<"typbasetype">([](const auto& row) { return row.Base().oid; }),
    Col<"typtypmod">([](const auto& row) { return row.Base().typmod; }),
    Col<"typndims">([](const auto& row) { return row.Base().ndims; }),
    Col<"typcollation">([](const auto& row) { return row.Base().collation; }),
    Col<"typnotnull">([](const auto& row) {
      return row.type.domain && row.type.domain->not_null;
    }),
    Col<"typdefault">(
      [](const auto& row, SystemScan& scan) -> std::optional<std::string> {
        const auto& domain = row.type.domain;
        if (!domain || !domain->default_value) {
          return std::nullopt;
        }
        return scan.PrinterForReader().Expression(*domain->default_value);
      }));

  static constexpr auto kRowType = Shape<kSql, const Object>(
    Col<"oid">(&TypeOidOf), Col<"typname">(kName), Col<"typnamespace">(kSchema),
    Col<"typowner">(kOwner), Col<"typarray">(&ArrayTypeOf),
    TypeColumns([](const auto&) -> const BuiltinType& { return kComposite; },
                [](const auto&) { return kComposite.align; }),
    kTypeTraits, Col<"typrelid">(kOid), Col<"typtypmod">(kAlways<-1>));

  static constexpr auto kArrayType = Shape<kSql, const ArrayRow>(
    Col<"oid">([](const auto& row) { return ArrayTypeOf(row.owner); }),
    Col<"typnamespace">([](const auto& row, SystemScan& scan) {
      return scan.SchemaOf(row.owner);
    }),
    Col<"typowner">([](const auto& row, SystemScan& scan) {
      return scan.OwnerOf(row.owner);
    }),
    TypeColumns([](const auto&) -> const BuiltinType& { return kArray; },
                [](const auto& row) { return row.Align() == 'd' ? 'd' : 'i'; }),
    kTypeTraits, Col<"typtypmod">(kAlways<-1>),
    Col<"typelem">([](const auto& row) { return TypeOidOf(row.owner); }),
    Col<"typname">([](const auto& row, SystemScan& scan) {
      return row.names.Of(scan.Version(), row.owner);
    }));

  static constexpr SystemKindShape kShapes[] = {
    {Kind::Type, SystemShapeOf<kEnumType>::kProvided},
    {Kind::Type, SystemShapeOf<kStructType>::kProvided},
    {Kind::Type, SystemShapeOf<kDomainType>::kProvided},
    {Kind::Type, SystemShapeOf<kArrayType>::kProvided},
    {Kind::Table, SystemShapeOf<kRowType>::kProvided},
    {Kind::Table, SystemShapeOf<kArrayType>::kProvided},
    {Kind::View, SystemShapeOf<kRowType>::kProvided},
    {Kind::View, SystemShapeOf<kArrayType>::kProvided},
  };

  void Row(const BuiltinType& type) {
    Emit<kBuiltinType>(type,
                       Visible([&] { return static_cast<Oid>(type.oid); }));
  }

  void Row(const Object& object, const catalog::TypeDefinition& type) {
    const auto visible = Visible([&] { return object.header.oid; });
    const auto array = Visible([&] { return type.array_type; });
    if (HasBaseType(object)) {
      const DomainRow domain{object};
      Emit<kDomainType>(domain, visible);
      Emit<kArrayType>({object, char{}, &domain, _arrays}, array);
    } else if (IsComposite(object)) {
      Emit<kStructType>(object, visible);
      Emit<kArrayType>({object, kComposite.align, nullptr, _arrays}, array);
    } else {
      Emit<kEnumType>(object, visible);
      Emit<kArrayType>({object, kEnum.align, nullptr, _arrays}, array);
    }
  }

  void Row(const Object& object, const catalog::TableDefinition&) {
    RowType(object);
  }

  void Row(const Object& object, const catalog::ViewDefinition&) {
    RowType(object);
  }

 private:
  void RowType(const Object& relation) {
    Emit<kRowType>(relation, Visible([&] { return TypeOidOf(relation); }));
    Emit<kArrayType>({relation, kComposite.align, nullptr, _arrays},
                     Visible([&] { return ArrayTypeOf(relation); }));
  }

  ArrayTypeNames _arrays;
};

}  // namespace

constinit const SystemTable gPgType = SystemTableOf<PgType>();

}  // namespace sdb::pg
