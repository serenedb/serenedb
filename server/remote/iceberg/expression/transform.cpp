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

#include "server/remote/iceberg/expression/transform.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <cstdint>
#include <limits>

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/remote/iceberg/expression/hash.hpp"
#include "server/remote/iceberg/metadata/column_definition.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"

namespace duckdb {

IcebergTransform::IcebergTransform() { type = IcebergTransformType::INVALID; }

bool IcebergTransform::TransformFunctionSupported(
  const std::string& transform_name) {
  if (transform_name == "day" || transform_name == "month" ||
      transform_name == "year" || transform_name == "hour" ||
      transform_name == "truncate" || transform_name == "bucket") {
    return true;
  }
  return false;
}

static std::vector<Identifier> PathInSchema(
  const IcebergTableSchema& schema, const ColumnRefExpression& written) {
  auto path = written.ColumnNames();
  const auto* level = &schema.columns;
  for (auto& part : path) {
    const auto found = FindName(
      *level, part,
      [](const auto& column) -> std::string_view { return column->name; });
    if (found.is_ambiguous) {
      ThrowAmbiguousName(part, written.GetQueryLocation());
    }
    if (!found) {
      break;
    }
    part = Identifier(found.name);
    level = &(*level)[found.position]->GetChildren();
  }
  return path;
}

IcebergTransform IcebergTransform::FromExpression(
  const ParsedExpression& expr, const IcebergTableSchema& schema,
  std::vector<std::reference_wrapper<const IcebergColumnDefinition>>&
    source_columns) {
  auto expr_type = expr.GetExpressionType();
  switch (expr_type) {
    case ExpressionType::COLUMN_REF: {
      const auto path =
        PathInSchema(schema, downCast<ColumnRefExpression>(expr));
      auto column_lookup = schema.GetFromPath(path, nullptr);
      if (!column_lookup) {
        auto column_name = absl::StrJoin(path, ".", IdentifierNameFormatter());
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("No column by the name '", column_name,
                                "' exists in the current schema (id: ",
                                schema.schema_id, ")"));
      }
      source_columns.emplace_back(*column_lookup);
      return IcebergTransform("identity");
    }
    case ExpressionType::STRUCT_EXTRACT: {
      auto& struct_extract = downCast<OperatorExpression>(expr);
      auto& children = struct_extract.GetChildren();
      if (children.size() != 2) {
        break;
      }
      auto& base = children[0];
      auto& field = children[1];
      if (base->GetExpressionType() != ExpressionType::COLUMN_REF) {
        break;
      }
      if (field->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
        break;
      }
      auto& field_literal = downCast<ConstantExpression>(*field).GetLiteral();
      if (field_literal.kind != LiteralKind::STRING) {
        break;
      }
      auto fields = downCast<ColumnRefExpression>(*base).ColumnNames();
      fields.emplace_back(field_literal.text);
      return FromExpression(ColumnRefExpression(std::move(fields)), schema,
                            source_columns);
    }
    case ExpressionType::FUNCTION: {
      auto& funcexpr = downCast<FunctionExpression>(expr);
      auto transform = funcexpr.FunctionName().GetIdentifierName();
      if (funcexpr.GetArguments().empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Unrecognized transform ('", transform, "')"));
      } else if (!IcebergTransform::TransformFunctionSupported(transform)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Unrecognized transform ('", transform, "')"));
      }

      auto& arguments = funcexpr.GetArguments();
      idx_t source_columns_offset = 0;
      idx_t constant_value;
      if (transform == "bucket" || transform == "truncate") {
        // Spark-compatible syntax: bucket(N, col) / truncate(W, col)
        if (arguments.size() < 2) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                          ERR_MSG(transform, " requires two arguments, e.g. ",
                                  transform, "(16, col)"));
        }
        auto& param_expr = arguments[0].GetExpression();
        if (param_expr.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
            ERR_MSG(transform, " first argument must be a constant integer"));
        }
        auto& const_literal =
          downCast<ConstantExpression>(param_expr).GetLiteral();
        int64_t raw_val;
        if (!const_literal.TryGetInt64(raw_val)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
            ERR_MSG(transform, " first argument must be a constant integer"));
        }
        if (raw_val <= 0) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
            ERR_MSG(transform, " requires a positive integer argument, got ",
                    raw_val));
        }
        constant_value = NumericCast<idx_t>(raw_val);
        absl::StrAppend(&transform, "[", constant_value, "]");
        //! Source columns start behind the constant argument
        source_columns_offset = 1;
      }

      //! Figure out the source id(s) of the transforms
      for (idx_t i = source_columns_offset; i < arguments.size(); i++) {
        auto& func_expr = arguments[i].GetExpression();
        auto tmp = FromExpression(func_expr, schema, source_columns);
        if (tmp.Type() != IcebergTransformType::IDENTITY) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
            ERR_MSG("Encountered a non-column source for the transform (",
                    func_expr.ToString(), ")"));
        }
      }

      auto res = IcebergTransform(transform);
      if (res.Type() == IcebergTransformType::BUCKET ||
          res.Type() == IcebergTransformType::TRUNCATE) {
        res.SetBucketOrTruncateValue(constant_value);
      }
      return res;
    }
    default:
      break;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Unsupported partition key type: ", expr.ToString()));
}

static int32_t TransformParameter(const std::string& transform,
                                  std::string_view name) {
  const auto start = name.size();
  const auto end = transform.size() - 1;
  int32_t value = 0;
  if (transform.size() < start + 3 || transform[start] != '[' ||
      transform[end] != ']' ||
      !TryCast::Operation(
        string_t(transform.data() + start + 1,
                 UnsafeNumericCast<uint32_t>(end - start - 1)),
        value, true) ||
      value <= 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG("Invalid partition transform '", transform,
                            "': its parameter must be a positive integer"));
  }
  return value;
}

IcebergTransform::IcebergTransform(const std::string& transform)
  : raw_transform(transform) {
  if (transform == "identity") {
    type = IcebergTransformType::IDENTITY;
  } else if (absl::StartsWith(transform, "bucket")) {
    type = IcebergTransformType::BUCKET;
    modulo = TransformParameter(transform, "bucket");
  } else if (absl::StartsWith(transform, "truncate")) {
    type = IcebergTransformType::TRUNCATE;
    width = TransformParameter(transform, "truncate");
  } else if (transform == "year") {
    type = IcebergTransformType::YEAR;
  } else if (transform == "month") {
    type = IcebergTransformType::MONTH;
  } else if (transform == "day") {
    type = IcebergTransformType::DAY;
  } else if (transform == "hour") {
    type = IcebergTransformType::HOUR;
  } else if (transform == "void") {
    type = IcebergTransformType::VOID;
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Unrecognized transform ('", transform, "')"));
  }
}

LogicalType IcebergTransform::GetSerializedType(
  const LogicalType& input) const {
  switch (type) {
    case IcebergTransformType::IDENTITY:
      return input;
    case IcebergTransformType::TRUNCATE:
      return input;
    case IcebergTransformType::BUCKET:
    case IcebergTransformType::YEAR:
    case IcebergTransformType::MONTH:
    case IcebergTransformType::HOUR:
    case IcebergTransformType::DAY:
      return LogicalType::INTEGER;
    case IcebergTransformType::VOID:
      return input;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Can't produce a result type for transform ", raw_transform,
                " and input type ", input.ToString()));
  }
}

std::string IcebergTransform::PartitionValueToString(
  const Value& partition_value) const {
  if (partition_value.IsNull()) {
    return "NULL";
  }
  switch (type) {
    case IcebergTransformType::DAY: {
      date_t d;
      d.days = partition_value.GetValue<int32_t>();
      return Date::ToString(d);
    }
    case IcebergTransformType::MONTH: {
      int32_t m = partition_value.GetValue<int32_t>();
      // Floor-divide to correctly handle months before 1970
      int32_t year = Date::EPOCH_YEAR + (m >= 0 ? m : m - 11) / 12;
      int32_t month = ((m % 12) + 12) % 12 + 1;
      return absl::StrCat(absl::Dec(year, absl::kZeroPad4), "-",
                          absl::Dec(month, absl::kZeroPad2));
    }
    case IcebergTransformType::YEAR: {
      return absl::StrCat(Date::EPOCH_YEAR +
                          partition_value.GetValue<int32_t>());
    }
    case IcebergTransformType::HOUR: {
      int64_t hours = partition_value.GetValue<int32_t>();
      timestamp_t ts(hours * Interval::MICROS_PER_HOUR);
      return Timestamp::ToString(ts);
    }
    default:
      return partition_value.ToString();
  }
}

void IcebergTransform::SetBucketOrTruncateValue(idx_t value) {
  switch (type) {
    case IcebergTransformType::BUCKET:
      modulo = value;
      return;
    case IcebergTransformType::TRUNCATE:
      width = value;
      return;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Cannot set bucket or modulo value for transform '",
                raw_transform, "'"));
  }
}

Value BucketTransform::ApplyTransform(const Value& constant,
                                      const IcebergTransform& transform) {
  return IcebergHash::BucketValue(
    constant, static_cast<int32_t>(transform.GetBucketModulo()));
}

Value TruncateTransform::ApplyTransform(const Value& constant,
                                        const IcebergTransform& transform) {
  if (constant.IsNull()) {
    // Iceberg spec: "All transforms must return null for a null input value"
    return Value(constant.type());
  }
  return IcebergHash::TruncateValue(constant, transform.GetTruncateWidth());
}

static int64_t EpochMicros(const Value& constant, std::string_view transform) {
  switch (constant.type().id()) {
    case LogicalTypeId::TIMESTAMP:
      return constant.GetValue<timestamp_t>().value;
    case LogicalTypeId::TIMESTAMP_TZ:
      return constant.GetValue<timestamp_tz_t>().value;
    case LogicalTypeId::TIMESTAMP_NS:
      return DateTrunc::ToMicros(constant.GetValue<timestamp_ns_t>()).value;
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return DateTrunc::ToMicros(constant.GetValue<timestamp_tz_ns_t>()).value;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("'", transform, "' transform for type ",
                              constant.type().ToString()));
  }
}

static date_t EpochDay(const Value& constant, std::string_view transform) {
  if (constant.type().id() == LogicalTypeId::DATE) {
    return constant.GetValue<date_t>();
  }
  return date_t(static_cast<int32_t>(DateTrunc::FloorDiv(
    EpochMicros(constant, transform), Interval::MICROS_PER_DAY)));
}

Value YearTransform::ApplyTransform(const Value& constant,
                                    const IcebergTransform&) {
  return Value::INTEGER(Date::ExtractYear(EpochDay(constant, "year")) -
                        Date::EPOCH_YEAR);
}

Value MonthTransform::ApplyTransform(const Value& constant,
                                     const IcebergTransform&) {
  int32_t year;
  int32_t month;
  int32_t day;
  Date::Convert(EpochDay(constant, "month"), year, month, day);
  return Value::INTEGER((year - Date::EPOCH_YEAR) * 12 + (month - 1));
}

Value DayTransform::ApplyTransform(const Value& constant,
                                   const IcebergTransform&) {
  return Value::INTEGER(EpochDay(constant, "day").days);
}

Value HourTransform::ApplyTransform(const Value& constant,
                                    const IcebergTransform&) {
  const auto hours = DateTrunc::FloorDiv(EpochMicros(constant, "hour"),
                                         Interval::MICROS_PER_HOUR);
  return Value::INTEGER(static_cast<int32_t>(
    std::clamp<int64_t>(hours, std::numeric_limits<int32_t>::min(),
                        std::numeric_limits<int32_t>::max())));
}

}  // namespace duckdb
