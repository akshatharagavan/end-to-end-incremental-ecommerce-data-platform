
# Olist Dataset Documentation

## Source
Brazilian E-Commerce Public Dataset by Olist

Source URL:
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

## License
CC BY-NC-SA 4.0

## Description
A relational Brazilian e-commerce dataset covering orders,
customers, sellers, products, payments, reviews and locations.

## Source files
1. olist_orders_dataset.csv
2. olist_customers_dataset.csv
3. olist_order_items_dataset.csv
4. olist_order_payments_dataset.csv
5. olist_order_reviews_dataset.csv
6. olist_products_dataset.csv
7. olist_sellers_dataset.csv
8. olist_geolocation_dataset.csv
9. product_category_name_translation.csv

## Data handling policy
- Original CSV files are preserved.
- Source files are excluded from Git.
- Profiling reports are stored in docs/.
- Data cleaning will happen in subsequent pipeline stages.

## Profiling
Run:
python scripts/profile_olist.py

Generated reports:
- olist_profile.csv
- olist_profile.json
