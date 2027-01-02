////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/variant/json_writer.hpp"
#include "iresearch/types/cast/variant/text_writer.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {
namespace {

struct ToVariantCastData : public BoundCastData {
 public:
  explicit ToVariantCastData(optional_ptr<ClientContext> client)
    : client(client) {}

  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<ToVariantCastData>(client);
  }

 public:
  optional_ptr<ClientContext> client;
};

struct VariantValues {
  const SelectionVector& rows;
  const SelectionVector& values;
  idx_t count;
};

class FromVariantCast {
 public:
  FromVariantCast(const RecursiveUnifiedVectorFormat& format,
                  const LogicalType& target, optional_ptr<ClientContext> client,
                  CastParameters& parameters)
    : variant(format),
      target(target),
      client(client),
      parameters(parameters),
      json_writer(client) {}

  bool Run(Vector& result, idx_t count) {
    //! a SQL NULL row stays a SQL NULL - rendering it as the JSON token `null`
    //! would make it indistinguishable from a JSON null actually stored in the
    //! variant
    for (idx_t row = 0; variant.CanHaveNull() && row < count; row++) {
      if (!variant.RowIsValid(row)) {
        FlatVector::SetNull(result, row, true);
      }
    }
    SelectionVector owned_sel;
    const VariantValues source{
      *FlatVector::IncrementalSelectionVector(),
      *ConstantVector::ZeroSelectionVector(count, owned_sel), count};
    ValidityMask converted(count);
    if (target.id() == LogicalTypeId::UNION) {
      ForEachValid(result, count, [&](idx_t row) {
        Fail(result, row, converted, [] { return "Can't convert VARIANT"; });
      });
    } else {
      Convert(result, source, converted);
    }
    return converted.CannotHaveNull();
  }

 private:
  struct NestedValues {
    explicit NestedValues(idx_t count)
      : owned_data(std::make_unique_for_overwrite<VariantNestedData[]>(count)),
        data(owned_data.get(), count),
        validity(count) {}

    void ConvertAsOther(idx_t i) {
      validity.SetInvalid(i);
      others.push_back(static_cast<uint32_t>(i));
    }

    std::unique_ptr<VariantNestedData[]> owned_data;
    std::span<VariantNestedData> data;
    ValidityMask validity;
    std::vector<uint32_t> others;
  };

  PlainVariantNode GetNode(const VariantValues& source, idx_t i) const {
    return {variant, source.rows.get_index(i), source.values[i]};
  }

  template<typename F>
  static void ForEachValid(const Vector& result, idx_t count, F&& f) {
    const auto& validity = FlatVector::Validity(result);
    for (idx_t i = 0; i < count; i++) {
      if (validity.RowIsValid(i)) {
        f(i);
      }
    }
  }

  void Convert(Vector& result, const VariantValues& source,
               ValidityMask& converted) {
    const auto& type = result.GetType();
    if (type.IsJSONType()) {
      return ConvertToJSON(result, source, converted);
    }
    const auto read_as = [&]<typename T>(auto&& read) IRS_FORCE_INLINE {
      ConvertDirect<T>(result, source, converted, read);
    };
    switch (type.id()) {
      case LogicalTypeId::STRUCT:
        return ConvertFields<true>(result, source, converted);
      case LogicalTypeId::TUPLE:
        return ConvertFields<false>(result, source, converted);
      case LogicalTypeId::LIST:
      case LogicalTypeId::MAP:
        return ConvertElements<true>(result, source, converted);
      case LogicalTypeId::ARRAY:
        return ConvertElements<false>(result, source, converted);
      case LogicalTypeId::BOOLEAN:
        return read_as.template operator()<bool>(
          [](PlainVariantNode node, bool& value) IRS_FORCE_INLINE {
            const auto type_id = node.GetTypeId();
            value = type_id == VariantLogicalType::BOOL_TRUE;
            return value || type_id == VariantLogicalType::BOOL_FALSE;
          });
      case LogicalTypeId::DECIMAL: {
        uint8_t width;
        uint8_t scale;
        type.GetDecimalProperties(width, scale);
        return irs::Resolve<DecimalTypes>(
          type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
            read_as.template operator()<T>(
              [&](PlainVariantNode node, T& value) IRS_FORCE_INLINE {
                if (node.GetTypeId() != VariantLogicalType::DECIMAL) {
                  return false;
                }
                const auto decimal = node.GetDecimal();
                if (decimal.width != width || decimal.scale != scale) {
                  return false;
                }
                value = decimal.GetValue<T>();
                return true;
              });
          });
      }
      default:
        return irs::ResolveOr<FixedVariantTypes::Join<TextVariantTypes>>(
          VariantTypes::FromSQL(type.id()),
          [&]<typename T, VariantLogicalType TYPE_ID> IRS_FORCE_INLINE {
            read_as.template operator()<T>(
              [&](PlainVariantNode node, T& value) IRS_FORCE_INLINE {
                if (node.GetTypeId() != TYPE_ID) {
                  return false;
                }
                if constexpr (std::is_same_v<T, string_t>) {
                  value = StringVector::CopyBlob(result, node.GetString());
                } else {
                  value = Load<T>(node.GetDataPointer());
                }
                return true;
              });
          },
          [&] {
            std::vector<uint32_t> others;
            ForEachValid(result, source.count, [&](idx_t i) {
              others.push_back(static_cast<uint32_t>(i));
            });
            ConvertOthers(result, source, others, converted);
          });
    }
  }

  template<typename T, typename READ>
  void ConvertDirect(Vector& result, const VariantValues& source,
                     ValidityMask& converted, READ&& read) {
    const auto data = FlatVector::GetDataMutable<T>(result);
    std::vector<uint32_t> others;
    ForEachValid(result, source.count, [&](idx_t i) IRS_FORCE_INLINE {
      if (!read(GetNode(source, i), data[i])) {
        others.push_back(static_cast<uint32_t>(i));
      }
    });
    ConvertOthers(result, source, others, converted);
  }

  void ConvertToJSON(Vector& result, const VariantValues& source,
                     ValidityMask& converted) {
    const auto data = FlatVector::GetDataMutable<string_t>(result);
    auto& heap = StringVector::GetStringHeap(result);
    std::string error;
    ForEachValid(result, source.count, [&](idx_t i) IRS_FORCE_INLINE {
      const auto json = json_writer.Write(GetNode(source, i), heap, error);
      if (json) {
        data[i] = *json;
      } else {
        Fail(result, i, converted, [&] { return error; });
      }
    });
  }

  NestedValues Collect(VariantLogicalType expected_type, const Vector& result,
                       const VariantValues& source) const {
    NestedValues nested(source.count);
    nested.validity.Copy(FlatVector::Validity(result), source.count);
    VariantUtils::CollectNestedData(
      variant, expected_type, source.rows, source.values, source.count,
      nested.data, nested.validity,
      [&](idx_t i) { nested.others.push_back(static_cast<uint32_t>(i)); });
    return nested;
  }

  template<bool IS_LIST>
  void ConvertElements(Vector& result, const VariantValues& source,
                       ValidityMask& converted) {
    const auto count = source.count;
    auto nested = Collect(VariantLogicalType::ARRAY, result, source);
    const idx_t array_size = [&] {
      if constexpr (IS_LIST) {
        return idx_t{0};
      } else {
        return ArrayType::GetSize(result.GetType());
      }
    }();
    idx_t element_count = IS_LIST ? 0 : count * array_size;
    for (idx_t i = 0; i < count; i++) {
      if (!nested.validity.RowIsValid(i)) {
        continue;
      }
      const auto size = nested.data[i].child_count;
      if constexpr (IS_LIST) {
        element_count += size;
      } else if (size != array_size) {
        nested.ConvertAsOther(i);
      }
    }
    FlatVector::SetNulls(result, nested.validity, count);

    const auto entries = [&] {
      if constexpr (IS_LIST) {
        ListVector::Reserve(result, element_count);
        return FlatVector::GetDataMutable<list_entry_t>(result);
      } else {
        return nullptr;
      }
    }();
    SelectionVector element_rows(element_count);
    SelectionVector element_values(element_count);
    idx_t offset = 0;
    for (idx_t i = 0; i < count; i++) {
      const bool is_valid = nested.validity.RowIsValid(i);
      if constexpr (IS_LIST) {
        entries[i] = {offset, is_valid ? nested.data[i].child_count : 0};
      } else {
        offset = i * array_size;
      }
      if (!is_valid) {
        continue;
      }
      const auto row = source.rows.get_index(i);
      const auto [size, first] = nested.data[i];
      for (uint32_t child = 0; child < size; child++, offset++) {
        element_rows.set_index(offset, row);
        element_values.set_index(offset,
                                 variant.GetValuesIndex(row, first + child));
      }
    }

    auto& elements = [&] -> Vector& {
      if constexpr (IS_LIST) {
        return ListVector::GetChildMutable(result);
      } else {
        return ArrayVector::GetChildMutable(result);
      }
    }();
    ValidityMask converted_elements(element_count);
    Convert(elements, {element_rows, element_values, element_count},
            converted_elements);
    if constexpr (IS_LIST) {
      ListVector::SetListSize(result, element_count);
    }
    if (result.GetType().id() == LogicalTypeId::MAP) {
      FlatVector::SetSize(result, count_t(count));
      MapValidityChecker checker(result, MapVector::GetKeys(result));
      ForEachValid(result, count, [&](idx_t i) {
        const auto reason = checker.CheckRow(i);
        if (reason != MapInvalidReason::VALID) {
          Fail(result, i, converted, [&] {
            return reason == MapInvalidReason::DUPLICATE_KEY
                     ? "Map keys must be unique, can't convert VARIANT"
                     : "Map keys can not be NULL, can't convert VARIANT";
          });
        }
      });
    }
    if (converted_elements.CanHaveNull()) {
      ForEachValid(result, count, [&](idx_t i) {
        const auto first = [&] {
          if constexpr (IS_LIST) {
            return entries[i].offset;
          } else {
            return i * array_size;
          }
        }();
        if (!converted_elements.CheckAllValid(
              first + nested.data[i].child_count, first)) {
          FailWithPart(result, i, converted);
        }
      });
    }
    ConvertOthers(result, source, nested.others, converted);
  }

  //! A TUPLE is read from a variant ARRAY - each element is read positionally
  //! into the matching tuple child
  template<bool HAS_KEYS>
  void ConvertFields(Vector& result, const VariantValues& source,
                     ValidityMask& converted) {
    const auto count = source.count;
    auto nested =
      Collect(HAS_KEYS ? VariantLogicalType::OBJECT : VariantLogicalType::ARRAY,
              result, source);
    FlatVector::SetNulls(result, nested.validity, count);

    const auto& fields = StructType::GetChildTypes(result.GetType());
    auto& children = StructVector::GetEntries(result);
    SelectionVector child_values(count);
    for (idx_t field = 0; field < fields.size(); field++) {
      const auto component = [&] {
        if constexpr (HAS_KEYS) {
          return VariantPathComponent(fields[field].first.GetIdentifierName());
        } else {
          return VariantPathComponent(NumericCast<uint32_t>(field));
        }
      }();
      ValidityMask found(count);
      VariantUtils::FindChildValues(variant, component, source.rows, count,
                                    nested.data, nested.validity, child_values,
                                    found);
      if (found.CanHaveNull()) {
        for (idx_t i = 0; i < count; i++) {
          if (found.RowIsValid(i)) {
            continue;
          }
          if (HAS_KEYS && IsFieldOmitted(fields, component.key,
                                         GetNode(source, i), nested.data[i])) {
            FlatVector::SetNull(children[field], i, true);
          } else {
            nested.ConvertAsOther(i);
            FlatVector::SetNull(result, i, true);
          }
        }
      }
      Convert(children[field], {source.rows, child_values, count}, converted);
    }
    ConvertOthers(result, source, nested.others, converted);
    if (converted.CanHaveNull()) {
      ForEachValid(result, count, [&](idx_t i) {
        if (!converted.RowIsValid(i)) {
          FailWithPart(result, i, converted);
        }
      });
    }
  }

  static bool IsFieldOmitted(const child_list_t<LogicalType>& fields,
                             std::string_view field, PlainVariantNode object,
                             const VariantNestedData& nested) {
    bool has_other = false;
    for (uint32_t child = 0; child < nested.child_count; child++) {
      const auto key = object.GetChildKey(nested.children_idx + child).AsView();
      if (absl::EqualsIgnoreCase(key, field)) {
        return false;
      }
      has_other = has_other || absl::c_any_of(fields, [&](const auto& other) {
                    return other.first.GetIdentifierName() == key;
                  });
    }
    return has_other;
  }

  void ConvertOthers(Vector& result, const VariantValues& source,
                     std::vector<uint32_t>& others, ValidityMask& converted) {
    if (others.empty()) {
      return;
    }
    if (result.GetType().id() == LogicalTypeId::VARCHAR) {
      VariantTextWriter writer(client);
      for (const auto i : others) {
        writer.Add(i, VariantNode(GetNode(source, i)));
      }
      writer.Write(result);
      return;
    }
    std::vector<uint32_t> group;
    while (!others.empty()) {
      const auto first = GetNode(source, others.front());
      const auto type_id = first.GetTypeId();
      LogicalType type = VariantTypes::ToSQL(type_id);
      std::optional<VariantDecimalData> decimal;
      if (type_id == VariantLogicalType::DECIMAL) {
        decimal.emplace(first.GetDecimal());
        type = LogicalType::DECIMAL(static_cast<uint8_t>(decimal->width),
                                    static_cast<uint8_t>(decimal->scale));
      }
      group.clear();
      group.reserve(others.size());
      size_t left = 0;
      for (const auto i : others) {
        const auto node = GetNode(source, i);
        bool is_same = node.GetTypeId() == type_id;
        if (decimal && is_same) {
          const auto other = node.GetDecimal();
          is_same =
            other.width == decimal->width && other.scale == decimal->scale;
        }
        if (is_same) {
          group.push_back(i);
        } else {
          others[left++] = i;
        }
      }
      others.resize(left);
      if (type_id == VariantLogicalType::VARIANT_NULL) {
        for (const auto i : group) {
          FlatVector::SetNull(result, i, true);
        }
      } else if (type.IsNested() || result.GetType().IsNested()) {
        for (const auto i : group) {
          ConvertAsValue(result, source, i, converted);
        }
      } else {
        ConvertWithCast(result, source, type, group, converted);
      }
    }
  }

  void ConvertWithCast(Vector& result, const VariantValues& source,
                       const LogicalType& type, std::span<const uint32_t> group,
                       ValidityMask& converted) {
    const auto count = group.size();
    SelectionVector rows(count);
    SelectionVector values(count);
    for (size_t i = 0; i < count; i++) {
      rows.set_index(i, source.rows.get_index(group[i]));
      values.set_index(i, source.values[group[i]]);
    }
    Vector typed(type, count);
    ValidityMask typed_converted(count);
    Convert(typed, {rows, values, count}, typed_converted);
    FlatVector::SetSize(typed, count_t(count));

    Vector cast(result.GetType(), count);
    if (!TryCast([&] {
          std::string error;
          return client ? VectorOperations::TryCast(*client, typed, cast, count,
                                                    &error)
                        : VectorOperations::DefaultTryCast(typed, cast, count,
                                                           &error);
        })) {
      const auto validity = cast.Validity();
      for (size_t i = 0; i < count; i++) {
        if (!validity.IsValid(i)) {
          FailValue(result, source, group[i], converted);
        }
      }
    }
    for (size_t first = 0, end = 0; first < count; first = end) {
      do {
        ++end;
      } while (end < count && group[end] == group[end - 1] + 1);
      VectorOperations::Copy(cast, result, end, first, group[first]);
    }
  }

  void ConvertAsValue(Vector& result, const VariantValues& source, idx_t i,
                      ValidityMask& converted) {
    std::optional<Value> cast;
    TryCast([&] {
      const auto value =
        VariantUtils::ConvertVariantToValue(GetNode(source, i));
      cast = client ? value.TryCastAs(*client, result.GetType())
                    : value.DefaultTryCastAs(result.GetType());
      return true;
    });
    if (cast) {
      result.SetValue(i, *cast);
    } else {
      FailValue(result, source, i, converted);
    }
  }

  //! Bind-time exceptions (e.g., incompatible struct layouts) should be treated
  //! as conversion failures
  template<typename CAST>
  static bool TryCast(CAST&& cast) {
    try {
      return cast();
    } catch (const irs::SyntaxErrorOrAccessRuleViolation&) {
      return false;
    }
  }

  void FailWithPart(Vector& result, idx_t i, ValidityMask& converted) {
    FlatVector::SetNull(result, i, true);
    converted.SetInvalid(i);
  }

  void FailValue(Vector& result, const VariantValues& source, idx_t i,
                 ValidityMask& converted) {
    Fail(result, i, converted,
         [&] { return Describe(result.GetType(), GetNode(source, i)); });
  }

  template<typename REASON>
  void Fail(Vector& result, idx_t i, ValidityMask& converted, REASON&& reason) {
    if (!has_failed) {
      has_failed = true;
      auto error = absl::StrCat(reason(), " to '", target.ToString(), "'");
      if (!parameters.error_message) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(error));
      }
      *parameters.error_message = std::move(error);
    }
    FailWithPart(result, i, converted);
  }

  static std::string Describe(const LogicalType& type, PlainVariantNode value) {
    const auto found = value.GetTypeId();
    const auto describe_nested = [&](VariantLogicalType expected,
                                     auto&& describe) -> std::string {
      if (found != expected) {
        return absl::StrCat("Expected to find VARIANT(",
                            magic_enum::enum_name(expected),
                            "), found VARIANT(", magic_enum::enum_name(found),
                            ") instead, can't convert");
      }
      return describe(value.GetNestedData());
    };
    switch (type.id()) {
      case LogicalTypeId::LIST:
      case LogicalTypeId::MAP:
        return describe_nested(
          VariantLogicalType::ARRAY,
          [](const VariantNestedData&) { return "Can't convert VARIANT"; });
      case LogicalTypeId::ARRAY:
        return describe_nested(
          VariantLogicalType::ARRAY, [&](const VariantNestedData& nested) {
            return absl::StrCat("Array size '", ArrayType::GetSize(type),
                                "' was expected, found '", nested.child_count,
                                "', can't convert VARIANT");
          });
      case LogicalTypeId::TUPLE:
        return describe_nested(
          VariantLogicalType::ARRAY, [](const VariantNestedData& nested) {
            return absl::StrCat("VARIANT(ARRAY) is missing element at index ",
                                nested.child_count, ", can't convert to TUPLE");
          });
      case LogicalTypeId::STRUCT:
        return describe_nested(
          VariantLogicalType::OBJECT, [&](const VariantNestedData& nested) {
            std::vector<std::string_view> keys;
            keys.reserve(nested.child_count);
            for (uint32_t child = 0; child < nested.child_count; child++) {
              keys.push_back(
                value.GetChildKey(nested.children_idx + child).AsView());
            }
            absl::c_sort(keys);
            std::string_view missing;
            for (const auto& [name, _] : StructType::GetChildTypes(type)) {
              if (!absl::c_binary_search(keys, name.GetIdentifierName())) {
                missing = name.GetIdentifierName();
                break;
              }
            }
            return absl::StrCat("VARIANT(OBJECT(", absl::StrJoin(keys, ","),
                                ")) is missing key '", missing, "'");
          });
      default:
        return absl::StrCat(
          "Can't convert VARIANT(", magic_enum::enum_name(found), ") value '",
          VariantUtils::ConvertVariantToValue(value).ToString(), "'");
    }
  }

  const UnifiedVariantVectorData variant;
  const LogicalType& target;
  optional_ptr<ClientContext> client;
  CastParameters& parameters;
  VariantJSONWriter json_writer;
  bool has_failed = false;
};

}  // namespace

static bool TryFromShreddedCast(Vector& variant_vec, Vector& result) {
  if (variant_vec.GetVectorType() != VectorType::SHREDDED_VECTOR) {
    // input vector is not shredded
    return false;
  }
  // check if we are fully shredded on this type
  if (result.GetType().IsNested()) {
    // shredded casts for nested types not yet supported
    return false;
  }
  auto& shredded_vec = ShreddedVector::GetShreddedVector(variant_vec);
  if (shredded_vec.GetType() == result.GetType()) {
    // direct type match: variant vector is fully shredded on this primitive
    // type
    result.Reference(shredded_vec);
    return true;
  }
  // check if this is a {typed_value ..., untyped_value ...} struct with an
  // empty (constant NULL) untyped_value
  if (ShreddedVector::IsFullyShredded(variant_vec) &&
      shredded_vec.GetType().id() == LogicalTypeId::STRUCT) {
    // it is! check if the type of the typed_value entry matches
    auto& shredded_entries = StructVector::GetEntries(shredded_vec);
    auto& typed_value = shredded_entries[VariantStats::TYPED_VALUE_INDEX];
    if (typed_value.GetType() == result.GetType()) {
      // the typed_value matches - directly reference it
      result.Reference(typed_value);
      return true;
    }
  }
  return false;
}

static bool CastFromVARIANT(Vector& variant_vec, Vector& result, idx_t count,
                            CastParameters& parameters) {
  if (TryFromShreddedCast(variant_vec, result)) {
    return true;
  }
  // fallback to conversion
  D_ASSERT(variant_vec.GetType().id() == LogicalTypeId::VARIANT);
  optional_ptr<ClientContext> client;
  if (parameters.cast_data) {
    client = downCast<ToVariantCastData>(*parameters.cast_data).client;
  }
  if (variant_vec.GetVectorType() == VectorType::SHREDDED_VECTOR &&
      result.GetType().id() == LogicalTypeId::VARCHAR &&
      !result.GetType().IsJSONType()) {
    const VariantIterator variants(variant_vec);
    VariantTextWriter writer(client);
    for (idx_t row = 0; row < count; row++) {
      writer.Add(row, variants.Root(row));
    }
    writer.Write(result);
    return true;
  }
  RecursiveUnifiedVectorFormat variant_format;
  Vector::RecursiveToUnifiedFormat(variant_vec, variant_format);
  const bool success =
    FromVariantCast(variant_format, result.GetType(), client, parameters)
      .Run(result, count);
  if (variant_vec.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
  return success;
}

BoundCastInfo DefaultCasts::VariantCastSwitch(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target) {
  D_ASSERT(source.id() == LogicalTypeId::VARIANT);
  switch (target.id()) {
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::MAP:
    case LogicalTypeId::UNION:
    case LogicalTypeId::ARRAY:
      break;
    default:
      if (!VariantTypes::Has(target.id())) {
        return TryVectorNullCast;
      }
  }
  return BoundCastInfo(CastFromVARIANT,
                       std::make_unique<ToVariantCastData>(input.context));
}

}  // namespace duckdb
