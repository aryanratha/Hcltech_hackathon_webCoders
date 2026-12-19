-- Fails if any Gold Fact_Sales row violates Net_Sales_Amount = Gross_Amount - Discount_Amount
SELECT
    invoice_id,
    invoice_line_no,
    gross_amount,
    discount_amount,
    net_sales_amount
FROM {{ ref('fact_sales') }}
WHERE ABS((gross_amount - discount_amount) - net_sales_amount) > 0.01
