//! Databricks/Snowflake-style `:` shorthand for `variant_get`, e.g.
//! `record:commit.collection` instead of `variant_get(record, 'commit.collection')`.
//!
//! DataFusion's SQL parser already turns `<expr>:<path>` into a
//! `BinaryOperator::Custom(":")` binary expression with the path as a string
//! literal (see `datafusion_sql::expr::planner::parse_json_access`); it just
//! has no built-in planner for that operator. This one maps it to
//! `variant_get`.
//!
//! <https://docs.databricks.com/gcp/en/semi-structured/variant#sql-shorthand-for-variant_get>

use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::ScalarUDF;
use datafusion_variant::{VariantGetUdf, VariantNormalizeUdf};
use sqlparser::ast::BinaryOperator;

#[derive(Debug)]
pub struct VariantColonOperatorPlanner;

impl ExprPlanner for VariantColonOperatorPlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let is_colon = matches!(&expr.op, BinaryOperator::Custom(name) if name == ":");
        if !is_colon {
            return Ok(PlannerResult::Original(expr));
        }

        let RawBinaryExpr { left, right, .. } = expr;
        let get = ScalarUDF::new_from_impl(VariantGetUdf::default()).call(vec![left, right]);
        // `variant_get` on a path that resolves to a Parquet-shredded leaf
        // returns a Variant whose physical layout still carries a
        // `typed_value` column, which then fails DataFusion's schema check
        // against the (unshredded) return type it statically planned.
        // `variant_normalize` re-serializes to the plain (metadata, value)
        // form, sidestepping that mismatch regardless of whether the
        // extracted path was shredded or not.
        let normalize = ScalarUDF::new_from_impl(VariantNormalizeUdf::default());
        Ok(PlannerResult::Planned(normalize.call(vec![get])))
    }
}
