use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::Result;
use wren_core::mdl::builder::{
    ColumnBuilder, ManifestBuilder, ModelBuilder, RelationshipBuilder,
};
use wren_core::mdl::context::Mode;
use wren_core::mdl::manifest::{JoinType, Manifest};
use wren_core::mdl::{create_wren_ctx, transform_sql_with_ctx, AnalyzedWrenMDL};

fn nested_relationship_manifest() -> Manifest {
    ManifestBuilder::new()
        .catalog("wren")
        .schema("test")
        .model(
            ModelBuilder::new("customers")
                .table_reference("customers")
                .column(ColumnBuilder::new("id", "int").build())
                .column(
                    ColumnBuilder::new("orders", "orders")
                        .relationship("orders_customer")
                        .build(),
                )
                .column(
                    ColumnBuilder::new_calculated("item_revenue", "double")
                        .expression("sum(orders.order_items.price)")
                        .build(),
                )
                .column(
                    ColumnBuilder::new_calculated("order_revenue", "double")
                        .expression("sum(orders.total)")
                        .build(),
                )
                .primary_key("id")
                .build(),
        )
        .model(
            ModelBuilder::new("orders")
                .table_reference("orders")
                .column(ColumnBuilder::new("id", "int").build())
                .column(ColumnBuilder::new("customer_id", "int").build())
                .column(ColumnBuilder::new("total", "double").build())
                .column(
                    ColumnBuilder::new("order_items", "order_items")
                        .relationship("orders_order_items")
                        .build(),
                )
                .primary_key("id")
                .build(),
        )
        .model(
            ModelBuilder::new("order_items")
                .table_reference("order_items")
                .column(ColumnBuilder::new("id", "int").build())
                .column(ColumnBuilder::new("order_id", "int").build())
                .column(ColumnBuilder::new("price", "double").build())
                .primary_key("id")
                .build(),
        )
        .relationship(
            RelationshipBuilder::new("orders_customer")
                .model("orders")
                .model("customers")
                .join_type(JoinType::ManyToOne)
                .condition("orders.customer_id = customers.id")
                .build(),
        )
        .relationship(
            RelationshipBuilder::new("orders_order_items")
                .model("order_items")
                .model("orders")
                .join_type(JoinType::ManyToOne)
                .condition("order_items.order_id = orders.id")
                .build(),
        )
        .build()
}

async fn plan(sql: &str) -> Result<String> {
    let properties = Arc::new(HashMap::new());
    let mdl = Arc::new(AnalyzedWrenMDL::analyze(
        nested_relationship_manifest(),
        Arc::clone(&properties),
        Mode::Unparse,
    )?);
    transform_sql_with_ctx(
        &create_wren_ctx(None, None),
        mdl,
        &[],
        properties,
        sql,
    )
    .await
}

#[tokio::test]
async fn nested_to_many_aggregate_is_rejected_to_prevent_row_multiplication() -> Result<()> {
    let error = plan("select item_revenue from customers")
        .await
        .unwrap_err()
        .to_string();

    assert!(
        error.contains("aggregates through two to-many relationship paths"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
async fn aggregate_over_one_to_many_relationship_remains_supported() -> Result<()> {
    let sql = plan("select order_revenue from customers").await?;
    assert!(sql.contains("SUM") || sql.contains("sum"), "{sql}");
    Ok(())
}
