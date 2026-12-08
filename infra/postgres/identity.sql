SELECT 'CREATE ROLE shopflow_identity LOGIN PASSWORD ''identity_local'''
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'shopflow_identity')\gexec

SELECT 'CREATE DATABASE identity OWNER shopflow_identity'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'identity')\gexec

REVOKE CONNECT ON DATABASE identity FROM PUBLIC;
