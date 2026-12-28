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

#include "iresearch/vector/variant.hpp"

#include "iresearch/types/variant/utils.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

Vector& VariantVector::GetKeys(Vector& vec) {
  return StructVector::GetEntries(vec)[0];
}
const Vector& VariantVector::GetKeys(const Vector& vec) {
  return StructVector::GetEntries(vec)[0];
}

Vector& VariantVector::GetChildren(Vector& vec) {
  return StructVector::GetEntries(vec)[1];
}
const Vector& VariantVector::GetChildren(const Vector& vec) {
  return StructVector::GetEntries(vec)[1];
}

Vector& VariantVector::GetChildrenKeysIndex(Vector& vec) {
  auto& children = ListVector::GetChildMutable(GetChildren(vec));
  return StructVector::GetEntries(children)[0];
}

Vector& VariantVector::GetChildrenValuesIndex(Vector& vec) {
  auto& children = ListVector::GetChildMutable(GetChildren(vec));
  return StructVector::GetEntries(children)[1];
}

Vector& VariantVector::GetValues(Vector& vec) {
  return StructVector::GetEntries(vec)[2];
}
const Vector& VariantVector::GetValues(const Vector& vec) {
  return StructVector::GetEntries(vec)[2];
}

Vector& VariantVector::GetValuesTypeId(Vector& vec) {
  auto& values = ListVector::GetChildMutable(GetValues(vec));
  return StructVector::GetEntries(values)[0];
}
const Vector& VariantVector::GetValuesTypeId(const Vector& vec) {
  auto& values = ListVector::GetChild(GetValues(vec));
  return StructVector::GetEntries(values)[0];
}

Vector& VariantVector::GetValuesByteOffset(Vector& vec) {
  auto& values = ListVector::GetChildMutable(GetValues(vec));
  return StructVector::GetEntries(values)[1];
}
const Vector& VariantVector::GetValuesByteOffset(const Vector& vec) {
  auto& values = ListVector::GetChild(GetValues(vec));
  return StructVector::GetEntries(values)[1];
}

Vector& VariantVector::GetData(Vector& vec) {
  return StructVector::GetEntries(vec)[3];
}
const Vector& VariantVector::GetData(const Vector& vec) {
  return StructVector::GetEntries(vec)[3];
}

const UnifiedVectorFormat& UnifiedVariantVector::GetKeys(
  const RecursiveUnifiedVectorFormat& vec) {
  return vec.children[0].unified;
}

const UnifiedVectorFormat& UnifiedVariantVector::GetKeysEntry(
  const RecursiveUnifiedVectorFormat& vec) {
  return vec.children[0].children[0].unified;
}

const UnifiedVectorFormat& UnifiedVariantVector::GetChildren(
  const RecursiveUnifiedVectorFormat& vec) {
  return vec.children[1].unified;
}

const UnifiedVectorFormat& UnifiedVariantVector::GetChildrenKeysIndex(
  const RecursiveUnifiedVectorFormat& vec) {
  return vec.children[1].children[0].children[0].unified;
}

const UnifiedVectorFormat& UnifiedVariantVector::GetChildrenValuesIndex(
  const RecursiveUnifiedVectorFormat& vec) {
  return vec.children[1].children[0].children[1].unified;
}

const UnifiedVectorFormat& UnifiedVariantVector::GetValues(
  const RecursiveUnifiedVectorFormat& vec) {
  return vec.children[2].unified;
}

const UnifiedVectorFormat& UnifiedVariantVector::GetValuesTypeId(
  const RecursiveUnifiedVectorFormat& vec) {
  auto& values = vec.children[2];
  return values.children[0].children[0].unified;
}

const UnifiedVectorFormat& UnifiedVariantVector::GetValuesByteOffset(
  const RecursiveUnifiedVectorFormat& vec) {
  auto& values = vec.children[2];
  return values.children[0].children[1].unified;
}

const UnifiedVectorFormat& UnifiedVariantVector::GetData(
  const RecursiveUnifiedVectorFormat& vec) {
  return vec.children[3].unified;
}

}  // namespace duckdb
