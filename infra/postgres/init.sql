CREATE ROLE shopflow_orders LOGIN PASSWORD 'orders_local';
CREATE ROLE shopflow_catalog LOGIN PASSWORD 'catalog_local';
CREATE ROLE shopflow_payments LOGIN PASSWORD 'payments_local';
CREATE ROLE shopflow_notifications LOGIN PASSWORD 'notifications_local';

CREATE DATABASE orders OWNER shopflow_orders;
CREATE DATABASE catalog OWNER shopflow_catalog;
CREATE DATABASE payments OWNER shopflow_payments;
CREATE DATABASE notifications OWNER shopflow_notifications;

REVOKE CONNECT ON DATABASE orders, catalog, payments, notifications FROM PUBLIC;
