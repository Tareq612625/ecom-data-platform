-- Relational schema for the ecom_airflow order dataset.
-- Each CREATE TABLE is guarded with an existence check, so running this script
-- is idempotent: tables that already exist are left untouched. Parent tables
-- come first so inline FKs resolve.

IF OBJECT_ID(N'dbo.categories', N'U') IS NULL
CREATE TABLE dbo.categories (
    category_id    BIGINT       NOT NULL,
    category_name  VARCHAR(50)  NOT NULL,
    CONSTRAINT PK_categories PRIMARY KEY (category_id)
);

IF OBJECT_ID(N'dbo.customers', N'U') IS NULL
CREATE TABLE dbo.customers (
    customer_id    BIGINT        NOT NULL,
    customer_name  VARCHAR(100)  NULL,
    email          VARCHAR(120)  NULL,
    city           VARCHAR(50)   NULL,
    segment        VARCHAR(20)   NULL,
    signup_date    DATE          NULL,
    CONSTRAINT PK_customers PRIMARY KEY (customer_id)
);

IF OBJECT_ID(N'dbo.items', N'U') IS NULL
CREATE TABLE dbo.items (
    item_id      BIGINT         NOT NULL,
    item_name    VARCHAR(100)   NULL,
    category_id  BIGINT         NOT NULL,
    brand        VARCHAR(50)    NULL,
    unit_price   DECIMAL(12, 2) NULL,
    CONSTRAINT PK_items PRIMARY KEY (item_id),
    CONSTRAINT FK_items_category
        FOREIGN KEY (category_id) REFERENCES dbo.categories (category_id)
);

IF OBJECT_ID(N'dbo.addresses', N'U') IS NULL
CREATE TABLE dbo.addresses (
    address_id    BIGINT        NOT NULL,
    customer_id   BIGINT        NOT NULL,
    label         VARCHAR(20)   NULL,
    address_line  VARCHAR(200)  NULL,
    city          VARCHAR(50)   NULL,
    postal_code   VARCHAR(10)   NULL,
    country       VARCHAR(5)    NULL,
    CONSTRAINT PK_addresses PRIMARY KEY (address_id),
    CONSTRAINT FK_addresses_customer
        FOREIGN KEY (customer_id) REFERENCES dbo.customers (customer_id)
);

IF OBJECT_ID(N'dbo.orders', N'U') IS NULL
CREATE TABLE dbo.orders (
    order_id             BIGINT         NOT NULL,
    customer_id          BIGINT         NOT NULL,
    shipping_address_id  BIGINT         NOT NULL,
    order_date           DATE           NULL,
    order_status         VARCHAR(20)    NULL,
    total_amount         DECIMAL(12, 2) NULL,
    CONSTRAINT PK_orders PRIMARY KEY (order_id),
    CONSTRAINT FK_orders_customer
        FOREIGN KEY (customer_id) REFERENCES dbo.customers (customer_id),
    CONSTRAINT FK_orders_address
        FOREIGN KEY (shipping_address_id) REFERENCES dbo.addresses (address_id)
);

IF OBJECT_ID(N'dbo.order_items', N'U') IS NULL
CREATE TABLE dbo.order_items (
    order_item_id  BIGINT         NOT NULL,
    order_id       BIGINT         NOT NULL,
    item_id        BIGINT         NOT NULL,
    quantity       INT            NULL,
    unit_price     DECIMAL(12, 2) NULL,
    line_amount    DECIMAL(12, 2) NULL,
    CONSTRAINT PK_order_items PRIMARY KEY (order_item_id),
    CONSTRAINT FK_order_items_order
        FOREIGN KEY (order_id) REFERENCES dbo.orders (order_id),
    CONSTRAINT FK_order_items_item
        FOREIGN KEY (item_id) REFERENCES dbo.items (item_id)
);

IF OBJECT_ID(N'dbo.order_payments', N'U') IS NULL
CREATE TABLE dbo.order_payments (
    payment_id      BIGINT         NOT NULL,
    order_id        BIGINT         NOT NULL,
    payment_method  VARCHAR(20)    NULL,
    amount          DECIMAL(12, 2) NULL,
    payment_status  VARCHAR(20)    NULL,
    paid_at         DATE           NULL,
    CONSTRAINT PK_order_payments PRIMARY KEY (payment_id),
    CONSTRAINT FK_order_payments_order
        FOREIGN KEY (order_id) REFERENCES dbo.orders (order_id)
);

IF OBJECT_ID(N'dbo.deliveries', N'U') IS NULL
CREATE TABLE dbo.deliveries (
    delivery_id      BIGINT       NOT NULL,
    order_id         BIGINT       NOT NULL,
    courier          VARCHAR(30)  NULL,
    delivery_status  VARCHAR(20)  NULL,
    shipped_date     DATE         NULL,
    delivered_date   DATE         NULL,
    CONSTRAINT PK_deliveries PRIMARY KEY (delivery_id),
    CONSTRAINT FK_deliveries_order
        FOREIGN KEY (order_id) REFERENCES dbo.orders (order_id)
);
