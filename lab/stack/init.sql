create role shop_owner login password 'shop_owner';
create role spark_user login password 'spark_user';
create role export_user login password 'export_user';
alter role shop_owner set lock_timeout = '5s';
create database airflow;
create database shop owner shop_owner;
