-- Rebuilds the warehouse from nothing. Run as shop_owner before every incident.
drop schema if exists raw, staging, marts cascade;
create schema raw;
create schema staging;
create schema marts;
create table raw.customers (customer_id text, country text, segment text);
create table raw.products (product_id text, category text);
create table raw.orders (order_id text, customer_id text, order_ts text, order_date text);
create table raw.order_items (order_id text, product_id text, quantity text, unit_price text);
create table staging.order_lines (
    order_id text, customer_id text, order_date date, country text, segment text,
    product_id text, quantity int, unit_price numeric(12, 2), customer_order_number int
);
grant usage on schema raw, staging to spark_user;
grant select on all tables in schema raw to spark_user;
grant select, insert, truncate on staging.order_lines to spark_user;
grant usage on schema raw to export_user;
grant all on all tables in schema raw to export_user;
