from database import db

async def get_pricing_analytics():
    """
    Perform pricing analytics
    """
    queries = {
        "actual_sales_price_gt_mrp": """
            SELECT order_number, sku_id, mrp, actual_sales_price
            FROM crm_data
            WHERE NULLIF(actual_sales_price, '')::numeric > NULLIF(mrp, '')::numeric
            LIMIT 10
        """,
        "actual_not_equal_final": """
            SELECT order_number, sku_id, actual_sales_price, final_sales_price
            FROM crm_data
            WHERE NULLIF(actual_sales_price, '')::numeric != NULLIF(final_sales_price, '')::numeric
            LIMIT 10
        """,
        "crm_vs_wms_declared": """
            SELECT c.order_number, c.sku_id, c.declared_price as crm_price, w.declared_price as wms_price,
                   c.declared_value as crm_value, w.declared_value as wms_value
            FROM crm_data c
            JOIN wms_data w ON c.order_number = w.order_number AND c.sku_id = w.sku_id::text
            WHERE NULLIF(c.declared_price, '')::numeric != NULLIF(w.declared_price, '')::numeric 
               OR NULLIF(c.declared_value, '')::numeric != NULLIF(w.declared_value, '')::numeric
            LIMIT 10
        """,
        "wms_declared_gt_mrp": """
            SELECT order_number, sku_id, declared_price, mrp
            FROM wms_data
            WHERE NULLIF(declared_price, '')::numeric > mrp
            LIMIT 10
        """,
        "refund_mismatch": """
            SELECT order_number, sku_id, refund_status, refund_amount_item_level
            FROM crm_data
            WHERE refund_status = 'No Need to Refund' AND NULLIF(refund_amount_item_level, '')::numeric > 0
            LIMIT 10
        """
    }
    results = {}
    for key, query in queries.items():
        rows = await db.fetch_rows(query)
        results[key] = [dict(row) for row in rows]
    return results

async def get_fulfillment_analytics():
    """
    Perform Fulfillment analytics
    """
    queries = {
        "sla_breaches": """
            SELECT order_number, sku_id, 
                   (NULLIF(shipping_time, '')::timestamp - NULLIF(manifestation_time, '')::timestamp) as ship_lag
            FROM crm_data
            WHERE (NULLIF(shipping_time, '')::timestamp - NULLIF(manifestation_time, '')::timestamp) < INTERVAL '0'
            LIMIT 10
        """,
        "time_discrepancies": """
            SELECT c.order_number, c.sku_id, c.shipping_time as crm_ship_time, w.shipping_time as wms_ship_time
            FROM crm_data c
            JOIN wms_data w ON c.order_number = w.order_number AND c.sku_id = w.sku_id::text
            WHERE ABS(EXTRACT(EPOCH FROM (NULLIF(c.shipping_time, '')::timestamp - NULLIF(w.shipping_time, '')::timestamp))) > 3600
            LIMIT 10
        """,
        "weight_discrepancies": """
            SELECT c.order_number, c.sku_id, c.shipment_weight as crm_weight, w.shipment_weight as wms_weight
            FROM crm_data c
            JOIN wms_data w ON c.order_number = w.order_number AND c.sku_id = w.sku_id::text
            WHERE (NULLIF(NULLIF(c.shipment_weight, ''), 'NaN')::numeric - NULLIF(NULLIF(w.shipment_weight::text, ''), 'NaN')::numeric) > 0.05
            LIMIT 10
        """
    }
    results = {}
    for key, query in queries.items():
        rows = await db.fetch_rows(query)
        results[key] = [dict(row) for row in rows]
    return results

async def get_return_refund_analytics():
    """
    Perform return & refund analytics
    """
    queries = {
        "blank_reverse_awb": """
            SELECT order_number, sku_id, reverse_pickup_status, reverse_awb_item_level
            FROM crm_data
            WHERE reverse_pickup_status IS NOT NULL AND (reverse_awb_item_level IS NULL OR reverse_awb_item_level = '')
            LIMIT 10
        """,
        "rto_not_received": """
            SELECT order_number, sku_id, rto_qty, warehouse_received_qty
            FROM crm_data
            WHERE NULLIF(rto_qty, '')::numeric > 0 AND (NULLIF(warehouse_received_qty, '')::numeric = 0 OR warehouse_received_qty IS NULL)
            LIMIT 10
        """
    }
    results = {}
    for key, query in queries.items():
        rows = await db.fetch_rows(query)
        results[key] = [dict(row) for row in rows]
    return results

async def get_payments_analytics():
    """
    Perform Payment analytics
    """
    queries = {
        "missing_3rd_party_trxn": """
            SELECT order_number, sku_id, "3rd_party_trxn_id"
            FROM crm_data
            WHERE payment_method != 'COD' AND ("3rd_party_trxn_id" IS NULL OR "3rd_party_trxn_id" = '')
            LIMIT 10
        """,
        "cod_fee_waived": """
            SELECT order_number, sku_id, payment_method, cod_service_fee
            FROM crm_data
            WHERE payment_method = 'COD' AND (NULLIF(cod_service_fee, '')::numeric = 0 OR cod_service_fee IS NULL)
            LIMIT 10
        """,
        "prepaid_with_cod_fee": """
            SELECT order_number, sku_id, payment_method, cod_service_fee
            FROM crm_data
            WHERE payment_method != 'COD' AND NULLIF(cod_service_fee, '')::numeric > 0
            LIMIT 10
        """
    }
    results = {}
    for key, query in queries.items():
        rows = await db.fetch_rows(query)
        results[key] = [dict(row) for row in rows]
    return results

async def get_loyalty_analytics():
    """
    Perform Loyalty analytics
    """    
    query = """
        SELECT order_number, sku_id, loyalty_points_credited_in_inr, forward_delivery_status
        FROM crm_data
        WHERE NULLIF(loyalty_points_credited_in_inr, '')::numeric > 0 AND forward_delivery_status != 'Delivered'
        LIMIT 10
    """
    rows = await db.fetch_rows(query)
    return {"loyalty_points_mismatch": [dict(row) for row in rows]}

async def get_reconciliation_analytics():
    """
    Perform Reconciliation analytics
    """    
    queries = {
        "in_crm_not_in_wms": """
            SELECT c.order_number, c.sku_id
            FROM crm_data c
            LEFT JOIN wms_data w ON c.order_number = w.order_number AND c.sku_id = w.sku_id::text
            WHERE w.order_number IS NULL
            LIMIT 10
        """,
        "in_wms_not_in_crm": """
            SELECT w.order_number, w.sku_id
            FROM wms_data w
            LEFT JOIN crm_data c ON w.order_number = c.order_number AND w.sku_id::text = c.sku_id
            WHERE c.order_number IS NULL
            LIMIT 10
        """
    }
    results = {}
    for key, query in queries.items():
        rows = await db.fetch_rows(query)
        results[key] = [dict(row) for row in rows]
    return results

async def get_qc_analytics():
    """
    Perform QC analytics
    """
    queries = {
        "qc_not_performed": """
            SELECT order_number, sku_id, warehouse_received_qty_item_level
            FROM crm_data
            WHERE NULLIF(warehouse_received_qty_item_level, '')::numeric > 0
            LIMIT 10
        """,
        "exception_without_reason": """
            SELECT order_number, sku_id, qc_exception_qty, exception_reason
            FROM crm_data
            WHERE NULLIF(qc_exception_qty, '')::numeric > 0 AND (exception_reason IS NULL OR exception_reason = '')
            LIMIT 10
        """
    }
    results = {}
    for key, query in queries.items():
        rows = await db.fetch_rows(query)
        results[key] = [dict(row) for row in rows]
    return results
