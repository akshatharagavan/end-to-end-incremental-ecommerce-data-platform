
# Dashboard Metric Definitions

| Metric | Definition |
|---|---|
| Total Orders | Count of rows in fact_orders |
| Product Revenue | Sum of fact_order_items.price |
| Average Order Value | Product revenue divided by distinct item order IDs |
| Freight Value | Sum of fact_order_items.freight_value |
| Total Item Value | Sum of fact_order_items.total_item_value |
| Monthly Revenue | Product revenue grouped by purchase month |
| Orders by Status | Order count grouped by order_status |
| Category Revenue | Product price grouped by product category |
| Seller Revenue | Product price grouped by seller |

## Important Grain Considerations

fact_orders has one row per order.

fact_order_items has one row per order item.

Do not sum order-level metrics after joining to order items
without accounting for the one-to-many relationship.

Product revenue excludes freight. Freight is shown separately.
