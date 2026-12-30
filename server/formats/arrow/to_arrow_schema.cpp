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

#include "server/formats/arrow/to_arrow_schema.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cstdlib>
#include <ranges>
#include <string>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/bit.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection_cache.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/schema_metadata.hpp"

namespace duckdb {

std::unique_ptr<char[]> AddName(std::string_view name) {
  auto name_ptr = std::make_unique_for_overwrite<char[]>(name.size() + 1);
  name.copy(name_ptr.get(), name.size());
  name_ptr[name.size()] = '\0';
  return name_ptr;
}

static std::string ArrowTimeZone(const std::string& name) {
  const auto offset = datetime::TimeZone::FixedOffset(name);
  if (!offset) {
    return name;
  }
  const auto minutes = std::abs(*offset) / Interval::SECS_PER_MINUTE;
  return absl::StrCat(
    *offset < 0 ? "-" : "+",
    absl::Dec(minutes / Interval::MINS_PER_HOUR, absl::kZeroPad2), ":",
    absl::Dec(minutes % Interval::MINS_PER_HOUR, absl::kZeroPad2));
}

static void ReleaseDuckDBArrowSchema(ArrowSchema* schema) {
  if (!schema || !schema->release) {
    return;
  }
  schema->release = nullptr;
  auto holder = static_cast<DuckDBArrowSchemaHolder*>(schema->private_data);
  schema->private_data = nullptr;

  delete holder;
}

void InitializeChild(ArrowSchema& child, DuckDBArrowSchemaHolder& root_holder,
                     std::string_view name = {}) {
  //! Child is cleaned up by parent
  child.private_data = nullptr;
  child.release = ReleaseDuckDBArrowSchema;

  // Store the child schema
  child.flags = ARROW_FLAG_NULLABLE;
  root_holder.owned_type_names.push_back(AddName(name));

  child.name = root_holder.owned_type_names.back().get();
  child.n_children = 0;
  child.children = nullptr;
  child.metadata = nullptr;
  child.dictionary = nullptr;
}

void SetArrowFormat(DuckDBArrowSchemaHolder& root_holder, ArrowSchema& child,
                    const LogicalType& type, ClientProperties& options,
                    ClientContext& context);

void SetArrowStructFormat(DuckDBArrowSchemaHolder& root_holder,
                          ArrowSchema& child, const LogicalType& type,
                          ClientProperties& options, ClientContext& context,
                          bool map_is_parent = false) {
  child.format = "+s";
  auto child_types = TupleType::NamedChildren(type);

  child.n_children = NumericCast<int64_t>(child_types.size());
  root_holder.nested_children.emplace_back();
  root_holder.nested_children.back().resize(child_types.size());
  root_holder.nested_children_ptr.emplace_back();
  root_holder.nested_children_ptr.back().resize(child_types.size());
  for (idx_t type_idx = 0; type_idx < child_types.size(); type_idx++) {
    root_holder.nested_children_ptr.back()[type_idx] =
      &root_holder.nested_children.back()[type_idx];
  }
  child.children =
    child_types.empty() ? nullptr : &root_holder.nested_children_ptr.back()[0];
  for (size_t type_idx = 0; type_idx < child_types.size(); type_idx++) {
    InitializeChild(*child.children[type_idx], root_holder);
    root_holder.owned_type_names.push_back(
      AddName(child_types[type_idx].first.GetIdentifierName()));
    child.children[type_idx]->name = root_holder.owned_type_names.back().get();
    SetArrowFormat(root_holder, *child.children[type_idx],
                   child_types[type_idx].second, options, context);
  }
  if (map_is_parent) {
    child.children[0]->flags = 0;  // Set the 'keys' field to non-nullable
  }
}

void SetArrowMapFormat(DuckDBArrowSchemaHolder& root_holder, ArrowSchema& child,
                       const LogicalType& type, ClientProperties& options,
                       ClientContext& context) {
  child.format = "+m";
  //! Map has one child which is a struct
  child.n_children = 1;
  root_holder.nested_children.emplace_back();
  root_holder.nested_children.back().resize(1);
  root_holder.nested_children_ptr.emplace_back();
  root_holder.nested_children_ptr.back().push_back(
    &root_holder.nested_children.back()[0]);
  InitializeChild(root_holder.nested_children.back()[0], root_holder);
  child.children = &root_holder.nested_children_ptr.back()[0];
  child.children[0]->name = "entries";
  child.children[0]->flags = 0;  // Set the 'entries' field to non-nullable
  SetArrowStructFormat(root_holder, **child.children,
                       ListType::GetChildType(type), options, context, true);
}

bool SetArrowExtension(DuckDBArrowSchemaHolder& root_holder, ArrowSchema& child,
                       const LogicalType& type, ClientContext& context) {
  if (HasArrowExtension(type)) {
    auto arrow_extension = GetArrowExtension(type);
    arrow_extension.PopulateArrowSchema(root_holder, child, type, context,
                                        arrow_extension);
    return true;
  }
  return false;
}

void SetArrowFormat(DuckDBArrowSchemaHolder& root_holder, ArrowSchema& child,
                    const LogicalType& type, ClientProperties& options,
                    ClientContext& context) {
  if (type.Base().IsNamed()) {
    // If it is a json type, we only export it as json if
    // arrow_lossless_conversion = True
    if (!(type.IsJSONType() && !options.arrow_lossless_conversion)) {
      if (SetArrowExtension(root_holder, child, type, context)) {
        return;
      }
    }
  }
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      if (options.arrow_lossless_conversion) {
        SetArrowExtension(root_holder, child, type, context);
      } else {
        child.format = "b";
      }
      break;
    case LogicalTypeId::TINYINT:
      child.format = "c";
      break;
    case LogicalTypeId::SMALLINT:
      child.format = "s";
      break;
    case LogicalTypeId::INTEGER:
      child.format = "i";
      break;
    case LogicalTypeId::BIGINT:
      child.format = "l";
      break;
    case LogicalTypeId::UTINYINT:
      child.format = "C";
      break;
    case LogicalTypeId::USMALLINT:
      child.format = "S";
      break;
    case LogicalTypeId::UINTEGER:
      child.format = "I";
      break;
    case LogicalTypeId::UBIGINT:
      child.format = "L";
      break;
    case LogicalTypeId::FLOAT:
      child.format = "f";
      break;
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::HUGEINT: {
      if (options.arrow_lossless_conversion) {
        SetArrowExtension(root_holder, child, type, context);
      } else {
        child.format = "d:38,0";
      }
      break;
    }
    case LogicalTypeId::DOUBLE:
      child.format = "g";
      break;
    case LogicalTypeId::UUID: {
      if (options.arrow_lossless_conversion) {
        SetArrowExtension(root_holder, child, type, context);
      } else if (options.arrow_offset_size == ArrowOffsetSize::LARGE) {
        // UUID is cast to a regular (non-view) string by the appender, so never
        // declare "vu".
        child.format = "U";
      } else {
        child.format = "u";
      }
      break;
    }
    case LogicalTypeId::VARCHAR:
      if (options.arrow_offset_size == ArrowOffsetSize::LARGE) {
        child.format = "U";
      } else {
        child.format = "u";
      }
      break;
    case LogicalTypeId::DATE:
      child.format = "tdD";
      break;
    case LogicalTypeId::TIME_TZ: {
      if (options.arrow_lossless_conversion) {
        SetArrowExtension(root_holder, child, type, context);
      } else {
        child.format = "ttu";
      }
      break;
    }
    case LogicalTypeId::TIME:
      child.format = "ttu";
      break;
    case LogicalTypeId::TIME_NS:
      child.format = "ttn";
      break;
    case LogicalTypeId::TIMESTAMP:
      child.format = "tsu:";
      break;
    case LogicalTypeId::TIMESTAMP_TZ: {
      root_holder.owned_type_names.push_back(
        AddName(absl::StrCat("tsu:", ArrowTimeZone(options.time_zone))));
      child.format = root_holder.owned_type_names.back().get();
      break;
    }
    case LogicalTypeId::TIMESTAMP_TZ_NS: {
      root_holder.owned_type_names.push_back(
        AddName(absl::StrCat("tsn:", ArrowTimeZone(options.time_zone))));
      child.format = root_holder.owned_type_names.back().get();
      break;
    }
    case LogicalTypeId::TIMESTAMP_SEC:
      child.format = "tss:";
      break;
    case LogicalTypeId::TIMESTAMP_NS:
      child.format = "tsn:";
      break;
    case LogicalTypeId::TIMESTAMP_MS:
      child.format = "tsm:";
      break;
    case LogicalTypeId::INTERVAL:
      child.format = "tin";
      break;
    case LogicalTypeId::DECIMAL: {
      uint8_t width, scale, bit_width;
      if (options.arrow_output_version <= ArrowFormatVersion::V1_4) {
        // Before version 1.4 all decimals were int128
        bit_width = 128;
      } else {
        switch (type.InternalType()) {
          case PhysicalType::INT16:
          case PhysicalType::INT32:
            bit_width = 32;
            break;
          case PhysicalType::INT64:
            bit_width = 64;
            break;
          case PhysicalType::INT128:
            bit_width = 128;
            break;
          default:
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INTERNAL_ERROR),
              ERR_MSG(
                "Unsupported internal type for a DECIMAL converted to Arrow"));
        }
      }

      type.GetDecimalProperties(width, scale);
      root_holder.owned_type_names.push_back(
        AddName(absl::StrCat("d:", width, ",", scale, ",", bit_width)));
      child.format = root_holder.owned_type_names.back().get();
      break;
    }
    case LogicalTypeId::SQLNULL: {
      child.format = "n";
      break;
    }
    case LogicalTypeId::BLOB:
      if (options.arrow_output_version >= ArrowFormatVersion::V1_4) {
        // Views are only introduced in arrow format v1.4
        child.format = "vz";
      } else if (options.arrow_offset_size == ArrowOffsetSize::LARGE) {
        child.format = "Z";
      } else {
        child.format = "z";
      }
      break;
    case LogicalTypeId::BIT: {
      if (options.arrow_lossless_conversion) {
        SetArrowExtension(root_holder, child, type, context);
      } else {
        if (options.arrow_output_version >= ArrowFormatVersion::V1_4) {
          // Views are only introduced in arrow format v1.4
          child.format = "vz";
        } else if (options.arrow_offset_size == ArrowOffsetSize::LARGE) {
          child.format = "Z";
        } else {
          child.format = "z";
        }
      }

      break;
    }
    case LogicalTypeId::LIST: {
      if (options.arrow_use_list_view &&
          options.arrow_output_version >= ArrowFormatVersion::V1_4) {
        // List views are only introduced in arrow format v1.4
        if (options.arrow_offset_size == ArrowOffsetSize::LARGE) {
          child.format = "+vL";
        } else {
          child.format = "+vl";
        }
      } else {
        if (options.arrow_offset_size == ArrowOffsetSize::LARGE) {
          child.format = "+L";
        } else {
          child.format = "+l";
        }
      }
      child.n_children = 1;
      root_holder.nested_children.emplace_back();
      root_holder.nested_children.back().resize(1);
      root_holder.nested_children_ptr.emplace_back();
      root_holder.nested_children_ptr.back().push_back(
        &root_holder.nested_children.back()[0]);
      InitializeChild(root_holder.nested_children.back()[0], root_holder);
      child.children = &root_holder.nested_children_ptr.back()[0];
      child.children[0]->name = "l";
      SetArrowFormat(root_holder, **child.children,
                     ListType::GetChildType(type), options, context);
      break;
    }
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE: {
      SetArrowStructFormat(root_holder, child, type, options, context);
      break;
    }
    case LogicalTypeId::ARRAY: {
      auto array_size = ArrayType::GetSize(type);
      auto& child_type = ArrayType::GetChildType(type);
      root_holder.owned_type_names.push_back(
        AddName(absl::StrCat("+w:", array_size)));
      child.format = root_holder.owned_type_names.back().get();

      child.n_children = 1;
      root_holder.nested_children.emplace_back();
      root_holder.nested_children.back().resize(1);
      root_holder.nested_children_ptr.emplace_back();
      root_holder.nested_children_ptr.back().push_back(
        &root_holder.nested_children.back()[0]);
      InitializeChild(root_holder.nested_children.back()[0], root_holder);
      child.children = &root_holder.nested_children_ptr.back()[0];
      SetArrowFormat(root_holder, **child.children, child_type, options,
                     context);
      break;
    }
    case LogicalTypeId::MAP: {
      SetArrowMapFormat(root_holder, child, type, options, context);
      break;
    }
    case LogicalTypeId::UNION: {
      auto& child_types = UnionType::CopyMemberTypes(type);
      child.n_children = NumericCast<int64_t>(child_types.size());
      root_holder.nested_children.emplace_back();
      root_holder.nested_children.back().resize(child_types.size());
      root_holder.nested_children_ptr.emplace_back();
      root_holder.nested_children_ptr.back().resize(child_types.size());
      for (idx_t type_idx = 0; type_idx < child_types.size(); type_idx++) {
        root_holder.nested_children_ptr.back()[type_idx] =
          &root_holder.nested_children.back()[type_idx];
      }
      child.children = &root_holder.nested_children_ptr.back()[0];
      for (size_t type_idx = 0; type_idx < child_types.size(); type_idx++) {
        InitializeChild(*child.children[type_idx], root_holder);

        root_holder.owned_type_names.push_back(
          AddName(child_types[type_idx].first.GetIdentifierName()));

        child.children[type_idx]->name =
          root_holder.owned_type_names.back().get();
        SetArrowFormat(root_holder, *child.children[type_idx],
                       child_types[type_idx].second, options, context);
      }

      root_holder.owned_type_names.push_back(AddName(absl::StrCat(
        "+us:",
        absl::StrJoin(std::views::iota(size_t{0}, child_types.size()), ","))));
      child.format = root_holder.owned_type_names.back().get();

      break;
    }
    case LogicalTypeId::ENUM: {
      // TODO what do we do with pointer enums here?
      switch (EnumType::GetPhysicalType(type)) {
        case PhysicalType::UINT8:
          child.format = "C";
          break;
        case PhysicalType::UINT16:
          child.format = "S";
          break;
        case PhysicalType::UINT32:
          child.format = "I";
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Unsupported Enum Internal Type"));
      }
      root_holder.nested_children.emplace_back();
      root_holder.nested_children.back().resize(1);
      root_holder.nested_children_ptr.emplace_back();
      root_holder.nested_children_ptr.back().push_back(
        &root_holder.nested_children.back()[0]);
      InitializeChild(root_holder.nested_children.back()[0], root_holder);
      child.dictionary = root_holder.nested_children_ptr.back()[0];
      // dict values are always written in the regular int32 layout (see
      // ArrowEnumData).
      child.dictionary->format = "u";
      break;
    }
    default: {
      // It is possible we can export this type as a registered extension
      auto success = SetArrowExtension(root_holder, child, type, context);
      if (!success) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unsupported Arrow type ", type.ToString()));
      }
    }
  }
}

void ArrowConverter::ToArrowSchema(ArrowSchema* out_schema,
                                   std::span<const LogicalType> types,
                                   std::span<const std::string> names,
                                   ClientProperties& options) {
  D_ASSERT(out_schema);
  D_ASSERT(types.size() == names.size());
  const idx_t column_count = types.size();
  // Allocate as unique_ptr first to clean-up properly on error
  auto root_holder = std::make_unique<DuckDBArrowSchemaHolder>();

  // Allocate the children
  root_holder->children.resize(column_count);
  root_holder->children_ptrs.resize(column_count, nullptr);
  for (size_t i = 0; i < column_count; ++i) {
    root_holder->children_ptrs[i] = &root_holder->children[i];
  }
  out_schema->children = root_holder->children_ptrs.data();
  out_schema->n_children = NumericCast<int64_t>(column_count);

  // Store the schema
  out_schema->format = "+s";  // struct apparently
  out_schema->flags = 0;
  out_schema->metadata = nullptr;
  out_schema->name = "duckdb_query_result";
  out_schema->dictionary = nullptr;

  // Configure all child schemas
  for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
    root_holder->owned_column_names.push_back(AddName(names[col_idx]));
    auto& child = root_holder->children[col_idx];
    InitializeChild(child, *root_holder, names[col_idx]);
    SetArrowFormat(*root_holder, child, types[col_idx], options,
                   *options.client_context);
  }

  // Release ownership to caller
  out_schema->private_data = root_holder.release();
  out_schema->release = ReleaseDuckDBArrowSchema;
}

}  // namespace duckdb
