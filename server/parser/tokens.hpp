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

#pragma once

namespace duckdb {

//===--------------------------------------------------------------------===//
// Statements
//===--------------------------------------------------------------------===//
class SQLStatement;

class AlterStatement;
class AttachStatement;
class CallStatement;
class CheckpointStatement;
class CopyDatabaseStatement;
class CopyStatement;
class CreateStatement;
class DeallocateStatement;
class DeleteStatement;
class DetachStatement;
class DiscardStatement;
class DropStatement;
class ExecuteJobStatement;
class ExecuteStatement;
class ExplainStatement;
class ExportStatement;
class ImportStatement;
class InsertStatement;
class LogicalPlanStatement;
class MergeIntoStatement;
class PragmaStatement;
class PrepareStatement;
class LockStatement;
class ReindexStatement;
class ResetVariableStatement;
class SelectStatement;
class SetConstraintsStatement;
class SetStatement;
class SetTransactionStatement;
class SetVariableStatement;
class TransactionStatement;
class TruncateStatement;
class UpdateStatement;
class UseStatement;
class VacuumStatement;

//===--------------------------------------------------------------------===//
// Query Node
//===--------------------------------------------------------------------===//
class QueryNode;
class SelectNode;
class SetOperationNode;
class RecursiveCTENode;
class UpdateQueryNode;
class DeleteQueryNode;
class InsertQueryNode;
class MergeQueryNode;

//===--------------------------------------------------------------------===//
// Expressions
//===--------------------------------------------------------------------===//
class ParsedExpression;

class ArrayOperatorExpression;
class BetweenExpression;
class CaseExpression;
class CastExpression;
class CollateExpression;
class ColumnRefExpression;
class ComparisonExpression;
class ConjunctionExpression;
class ConstantExpression;
class DefaultExpression;
class FunctionExpression;
class LambdaExpression;
class LambdaRefExpression;
class OperatorExpression;
class ParameterExpression;
class PositionalReferenceExpression;
class StarExpression;
class SubqueryExpression;
class TypeExpression;
class WindowExpression;

//===--------------------------------------------------------------------===//
// TableRefs
//===--------------------------------------------------------------------===//
class TableRef;

class BaseTableRef;
class BoundRefWrapper;
class FileRef;
class JoinRef;
class SubqueryRef;
class TableFunctionRef;
class EmptyTableRef;
class ExpressionListRef;
class ColumnDataRef;
class MatchRecognizeRef;
class PivotRef;
class ShowRef;

//===--------------------------------------------------------------------===//
// Other
//===--------------------------------------------------------------------===//
class SampleOptions;
class MergeIntoAction;

}  // namespace duckdb
