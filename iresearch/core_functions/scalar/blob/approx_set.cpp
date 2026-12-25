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

#include "iresearch/core_functions/approx_set.hpp"

#include <algorithm>
#include <cmath>
#include <optional>

#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/core_functions/scalar/blob_functions.hpp"

namespace duckdb {

namespace {

using irs::SetSketch;

void ApproxSetCountFunction(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, int64_t>(args.data[0], result, [](const string_t &set) {
		return static_cast<int64_t>(std::min(std::round(ApproxSetBlob::ReadCount(set)), 0x1p62));
	});
}

template <void (SetSketch::*COMBINE)(const SetSketch &, const SetSketch &)>
void ApproxSetCombineFunction(DataChunk &args, ExpressionState &, Vector &result) {
	auto &heap = StringVector::GetStringHeap(result);
	SetSketch left;
	SetSketch right;
	SetSketch combined;
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, [&](const string_t &left_blob, const string_t &right_blob) {
		    ApproxSetBlob::Read(left_blob, left);
		    ApproxSetBlob::Read(right_blob, right);
		    (combined.*COMBINE)(left, right);
		    return heap.AddBlob(ApproxSetBlob::Write(combined).Bytes());
	    });
}

void ApproxSetJaccardFunction(DataChunk &args, ExpressionState &, Vector &result) {
	SetSketch left;
	SetSketch right;
	BinaryExecutor::Execute<string_t, string_t, double>(
	    args.data[0], args.data[1], result,
	    [&](const string_t &left_blob, const string_t &right_blob) -> std::optional<double> {
		    ApproxSetBlob::Read(left_blob, left);
		    ApproxSetBlob::Read(right_blob, right);
		    return SetSketch::Jaccard(left, right);
	    });
}

ScalarFunction MakeApproxSetPair(const LogicalType &result, scalar_function_t function) {
	ScalarFunction fun({}, result, std::move(function));
	fun.GetSignature().AddParameter("set1", LogicalType::BLOB).AddParameter("set2", LogicalType::BLOB);
	fun.SetFallible();
	return fun;
}

} // namespace

ScalarFunction ApproxSetCountFun::GetFunction() {
	ScalarFunction fun({}, LogicalType::BIGINT, ApproxSetCountFunction);
	fun.GetSignature().AddParameter("set", LogicalType::BLOB);
	fun.SetFallible();
	return fun;
}

ScalarFunction ApproxSetUnionFun::GetFunction() {
	return MakeApproxSetPair(LogicalType::BLOB, ApproxSetCombineFunction<&SetSketch::Union>);
}

ScalarFunction ApproxSetIntersectFun::GetFunction() {
	return MakeApproxSetPair(LogicalType::BLOB, ApproxSetCombineFunction<&SetSketch::Intersect>);
}

ScalarFunction ApproxSetExceptFun::GetFunction() {
	return MakeApproxSetPair(LogicalType::BLOB, ApproxSetCombineFunction<&SetSketch::Except>);
}

ScalarFunction ApproxSetJaccardFun::GetFunction() {
	return MakeApproxSetPair(LogicalType::DOUBLE, ApproxSetJaccardFunction);
}

} // namespace duckdb
