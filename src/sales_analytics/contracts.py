"""Authoritative schema contracts, row expectations, and FK graph for 10M Sales Lakehouse."""

from __future__ import annotations

from sales_analytics.dq import ColumnSpec

SALES_SPECS: tuple[ColumnSpec, ...] = (
    ColumnSpec("sales_key", "sales_key", "long", nullable=False),
    ColumnSpec("order_id", "order_id", "long", nullable=False),
    ColumnSpec("order_date_key", "order_date_key", "int", nullable=False),
    ColumnSpec("ship_date_key", "ship_date_key", "int", nullable=False),
    ColumnSpec("product_key", "product_key", "int", nullable=False),
    ColumnSpec("geography_key", "geography_key", "int", nullable=False),
    ColumnSpec("sales_channel_key", "sales_channel_key", "int", nullable=False),
    ColumnSpec("order_priority_key", "order_priority_key", "int", nullable=False),
    ColumnSpec("units_sold", "units_sold", "int", nullable=False),
    ColumnSpec("net_unit_price_usd", "unit_price", "decimal(18,2)", nullable=False),
    ColumnSpec("unit_cost_usd", "unit_cost", "decimal(18,2)", nullable=False),
    ColumnSpec("net_revenue_usd", "total_revenue", "decimal(18,2)", nullable=False),
    ColumnSpec("total_cost", "total_cost", "decimal(18,2)", nullable=False),
    ColumnSpec("net_profit_usd", "total_profit", "decimal(18,2)", nullable=False),
    ColumnSpec("delivery_days", "delivery_days", "int", nullable=False),
    ColumnSpec("unit_margin", "unit_margin", "decimal(18,2)", nullable=False),
    ColumnSpec("profit_margin_pct", "profit_margin_pct", "decimal(18,4)", nullable=False),
)

BUDGET_SPECS: tuple[ColumnSpec, ...] = (
    ColumnSpec("budget_key", "budget_key", "long", nullable=False),
    ColumnSpec("budget_month_key", "budget_month_key", "int", nullable=False),
    ColumnSpec("product_key", "product_key", "int", nullable=False),
    ColumnSpec("region", "region", "string", nullable=False),
    ColumnSpec("budget_version", "budget_version", "string", nullable=False),
    ColumnSpec("budget_method", "budget_method", "string", nullable=False),
    ColumnSpec("budget_units", "budget_units", "long", nullable=False),
    ColumnSpec("budget_revenue_usd", "budget_revenue_usd", "decimal(18,2)", nullable=False),
    ColumnSpec("budget_tax_usd", "budget_tax_usd", "decimal(18,2)", nullable=False),
    ColumnSpec("budget_cost_usd", "budget_cost_usd", "decimal(18,2)", nullable=False),
    ColumnSpec("budget_profit_usd", "budget_profit_usd", "decimal(18,2)", nullable=False),
    ColumnSpec("budget_net_profit_usd", "budget_net_profit_usd", "decimal(18,2)", nullable=False),
    ColumnSpec(
        "budget_profit_margin_pct", "budget_profit_margin_pct", "decimal(18,4)", nullable=False
    ),
    ColumnSpec("variance_tolerance_pct", "variance_tolerance_pct", "decimal(18,4)", nullable=False),
    ColumnSpec("approval_status", "approval_status", "string", nullable=False),
    ColumnSpec("owner_department", "owner_department", "string", nullable=False),
)

DATE_SPECS: tuple[ColumnSpec, ...] = (
    ColumnSpec("date_key", "date_key", "int", nullable=False),
    ColumnSpec("full_date", "full_date", "date", nullable=False),
    ColumnSpec("year", "year", "int", nullable=False),
    ColumnSpec("quarter_number", "quarter_number", "int", nullable=False),
    ColumnSpec("quarter_name", "quarter_name", "string", nullable=False),
    ColumnSpec("year_quarter", "year_quarter", "string", nullable=False),
    ColumnSpec("fiscal_year", "fiscal_year", "int", nullable=False),
    ColumnSpec("fiscal_quarter", "fiscal_quarter", "string", nullable=False),
    ColumnSpec("month_number", "month_number", "int", nullable=False),
    ColumnSpec("month_name", "month_name", "string", nullable=False),
    ColumnSpec("month_short_name", "month_short_name", "string", nullable=False),
    ColumnSpec("year_month", "year_month", "string", nullable=False),
    ColumnSpec("week_number", "week_number", "int", nullable=False),
    ColumnSpec("day_of_month", "day_of_month", "int", nullable=False),
    ColumnSpec("day_of_week_number", "day_of_week_number", "int", nullable=False),
    ColumnSpec("day_of_week_name", "day_of_week_name", "string", nullable=False),
    ColumnSpec("is_weekend", "is_weekend", "boolean", nullable=False),
    ColumnSpec("is_business_day", "is_business_day", "boolean", nullable=False),
    ColumnSpec("is_holiday", "is_holiday", "boolean", nullable=False),
    ColumnSpec("holiday_name", "holiday_name", "string", nullable=True),
    ColumnSpec("is_q4_peak", "is_q4_peak", "boolean", nullable=False),
    ColumnSpec("season", "season", "string", nullable=False),
)

PRODUCT_SPECS: tuple[ColumnSpec, ...] = (
    ColumnSpec("product_key", "product_key", "int", nullable=False),
    ColumnSpec("sku_code", "sku_code", "string", nullable=False),
    ColumnSpec("item_type", "item_type", "string", nullable=False),
    ColumnSpec("subcategory", "subcategory", "string", nullable=False),
    ColumnSpec("brand", "brand", "string", nullable=False),
    ColumnSpec("price_tier", "price_tier", "string", nullable=False),
    ColumnSpec("product_name", "product_name", "string", nullable=False),
    ColumnSpec("product_sort_order", "product_sort_order", "int", nullable=False),
    ColumnSpec("base_unit_price_usd", "base_unit_price_usd", "decimal(18,2)", nullable=False),
    ColumnSpec("base_unit_cost_usd", "base_unit_cost_usd", "decimal(18,2)", nullable=False),
    ColumnSpec("unit_weight_kg", "unit_weight_kg", "decimal(10,4)", nullable=False),
    ColumnSpec("supplier_id", "supplier_id", "string", nullable=False),
    ColumnSpec("supplier_name", "supplier_name", "string", nullable=False),
    ColumnSpec("country_of_origin", "country_of_origin", "string", nullable=False),
    ColumnSpec("is_perishable", "is_perishable", "boolean", nullable=False),
    ColumnSpec("shelf_life_days", "shelf_life_days", "int", nullable=True),
    ColumnSpec("fragility_rating", "fragility_rating", "string", nullable=False),
    ColumnSpec("reorder_point_units", "reorder_point_units", "int", nullable=False),
    ColumnSpec("lead_time_days", "lead_time_days", "int", nullable=False),
    ColumnSpec("tax_category", "tax_category", "string", nullable=False),
    ColumnSpec("is_active", "is_active", "boolean", nullable=False),
    ColumnSpec("launch_year", "launch_year", "int", nullable=False),
    ColumnSpec("sustainability_score", "sustainability_score", "decimal(6,2)", nullable=False),
    ColumnSpec("product_description", "product_description", "string", nullable=False),
)

GEOGRAPHY_SPECS: tuple[ColumnSpec, ...] = (
    ColumnSpec("geography_key", "geography_key", "int", nullable=False),
    ColumnSpec("country", "country", "string", nullable=False),
    ColumnSpec("iso_code_2", "iso_code_2", "string", nullable=False),
    ColumnSpec("iso_code_3", "iso_code_3", "string", nullable=False),
    ColumnSpec("region", "region", "string", nullable=False),
    ColumnSpec("subregion", "subregion", "string", nullable=False),
    ColumnSpec("market_weight", "market_weight", "decimal(10,4)", nullable=False),
    ColumnSpec("regional_price_index", "regional_price_index", "decimal(10,4)", nullable=False),
    ColumnSpec("base_transit_days", "base_transit_days", "int", nullable=False),
    ColumnSpec("vat_rate", "vat_rate", "decimal(10,4)", nullable=False),
    ColumnSpec("local_currency", "local_currency", "string", nullable=False),
    ColumnSpec("fx_rate_to_usd", "fx_rate_to_usd", "decimal(14,6)", nullable=False),
    ColumnSpec("timezone_utc_offset", "timezone_utc_offset", "decimal(5,2)", nullable=False),
    ColumnSpec("gdpr_regulated", "gdpr_regulated", "boolean", nullable=False),
    ColumnSpec("data_residency_zone", "data_residency_zone", "string", nullable=False),
    ColumnSpec("economic_tier", "economic_tier", "string", nullable=False),
    ColumnSpec("phone_prefix", "phone_prefix", "string", nullable=False),
    ColumnSpec("geography_name", "geography_name", "string", nullable=False),
)

SALESCHANNEL_SPECS: tuple[ColumnSpec, ...] = (
    ColumnSpec("sales_channel_key", "sales_channel_key", "int", nullable=False),
    ColumnSpec("sales_channel", "sales_channel", "string", nullable=False),
    ColumnSpec("sales_channel_name", "sales_channel_name", "string", nullable=False),
    ColumnSpec("channel_sort_order", "channel_sort_order", "int", nullable=False),
    ColumnSpec("channel_fee_pct", "channel_fee_pct", "decimal(10,4)", nullable=False),
    ColumnSpec("channel_type", "channel_type", "string", nullable=False),
    ColumnSpec("requires_3ds_auth", "requires_3ds_auth", "boolean", nullable=False),
    ColumnSpec("avg_conversion_rate", "avg_conversion_rate", "decimal(10,4)", nullable=False),
    ColumnSpec("support_tier", "support_tier", "string", nullable=False),
)

ORDERPRIORITY_SPECS: tuple[ColumnSpec, ...] = (
    ColumnSpec("order_priority_key", "order_priority_key", "int", nullable=False),
    ColumnSpec("order_priority_code", "order_priority_code", "string", nullable=False),
    ColumnSpec("order_priority_name", "order_priority_name", "string", nullable=False),
    ColumnSpec("priority_sort_order", "priority_sort_order", "int", nullable=False),
    ColumnSpec("shipping_multiplier", "shipping_multiplier", "decimal(10,4)", nullable=False),
    ColumnSpec("max_handling_days", "max_handling_days", "int", nullable=False),
    ColumnSpec("sla_delivery_days", "sla_delivery_days", "int", nullable=False),
    ColumnSpec("escalation_required", "escalation_required", "boolean", nullable=False),
)

CSV_TABLE_SPECS: dict[str, tuple[ColumnSpec, ...]] = {
    "budget": BUDGET_SPECS,
    "date": DATE_SPECS,
    "product": PRODUCT_SPECS,
    "geography": GEOGRAPHY_SPECS,
    "saleschannel": SALESCHANNEL_SPECS,
    "orderpriority": ORDERPRIORITY_SPECS,
}

EXPECTED_ROW_COUNTS: dict[str, int] = {
    "sales": 10_000_000,
    "budget": 204_316,
    "date": 2_191,
    "product": 240,
    "geography": 30,
    "saleschannel": 2,
    "orderpriority": 4,
}

EXPECTED_COLUMN_COUNTS: dict[str, int] = {
    "sales": len(SALES_SPECS),
    **{name: len(specs) for name, specs in CSV_TABLE_SPECS.items()},
}

PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "sales": ("sales_key",),
    "budget": ("budget_key",),
    "date": ("date_key",),
    "product": ("product_key",),
    "geography": ("geography_key",),
    "saleschannel": ("sales_channel_key",),
    "orderpriority": ("order_priority_key",),
}

FOREIGN_KEYS: tuple[tuple[str, str, str, str], ...] = (
    ("sales", "order_date_key", "date", "date_key"),
    ("sales", "ship_date_key", "date", "date_key"),
    ("sales", "product_key", "product", "product_key"),
    ("sales", "geography_key", "geography", "geography_key"),
    ("sales", "sales_channel_key", "saleschannel", "sales_channel_key"),
    ("sales", "order_priority_key", "orderpriority", "order_priority_key"),
    ("budget", "budget_month_key", "date", "date_key"),
    ("budget", "product_key", "product", "product_key"),
)
