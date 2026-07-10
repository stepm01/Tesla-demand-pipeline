"""
Generate realistic retail demand planning data.
Creates CSVs for stores, products, and daily sales transactions.
Data mirrors patterns you'd see in real demand planning:
- Seasonality (holiday spikes, summer dips)
- Store-level variance
- Product category trends
- Intentional anomalies for the AI quality checker to catch
"""

import pandas as pd
import numpy as np
import os
from datetime import datetime, timedelta

np.random.seed(42)

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), '..', 'data')
os.makedirs(OUTPUT_DIR, exist_ok=True)


def generate_stores():
    stores = pd.DataFrame({
        'store_id': range(1, 21),
        'store_name': [f'Store {i}' for i in range(1, 21)],
        'city': [
            'San Francisco', 'Los Angeles', 'San Diego', 'Sacramento', 'San Jose',
            'Fremont', 'Oakland', 'Seattle', 'Portland', 'Phoenix',
            'Austin', 'Dallas', 'Houston', 'Denver', 'Chicago',
            'Miami', 'Atlanta', 'Boston', 'New York', 'Detroit'
        ],
        'state': [
            'CA', 'CA', 'CA', 'CA', 'CA',
            'CA', 'CA', 'WA', 'OR', 'AZ',
            'TX', 'TX', 'TX', 'CO', 'IL',
            'FL', 'GA', 'MA', 'NY', 'MI'
        ],
        'region': [
            'West', 'West', 'West', 'West', 'West',
            'West', 'West', 'Northwest', 'Northwest', 'Southwest',
            'South', 'South', 'South', 'Mountain', 'Midwest',
            'Southeast', 'Southeast', 'Northeast', 'Northeast', 'Midwest'
        ]
    })
    stores.to_csv(os.path.join(OUTPUT_DIR, 'stores.csv'), index=False)
    print(f"Generated {len(stores)} stores")
    return stores


def generate_products():
    categories = {
        'Electronics': [
            ('Wireless Charger', 29.99), ('USB-C Cable', 12.99), ('Bluetooth Speaker', 49.99),
            ('Phone Case', 19.99), ('Screen Protector', 9.99), ('Power Bank', 39.99),
        ],
        'Home & Garden': [
            ('LED Bulb Pack', 14.99), ('Extension Cord', 22.99), ('Smart Plug', 24.99),
            ('Air Purifier Filter', 34.99), ('Tool Set', 44.99), ('Garden Hose', 29.99),
        ],
        'Apparel': [
            ('T-Shirt', 19.99), ('Running Shoes', 89.99), ('Baseball Cap', 24.99),
            ('Socks 6-Pack', 14.99), ('Jacket', 69.99), ('Sunglasses', 34.99),
        ],
        'Food & Beverage': [
            ('Coffee Beans 1lb', 12.99), ('Protein Bars 12pk', 24.99), ('Energy Drink 6pk', 9.99),
            ('Trail Mix', 7.99), ('Sparkling Water 12pk', 6.99), ('Snack Box', 15.99),
        ],
    }

    products = []
    pid = 1
    for category, items in categories.items():
        for name, price in items:
            products.append({
                'product_id': pid,
                'product_name': name,
                'category': category,
                'sub_category': category,
                'unit_price': price
            })
            pid += 1

    products_df = pd.DataFrame(products)
    products_df.to_csv(os.path.join(OUTPUT_DIR, 'products.csv'), index=False)
    print(f"Generated {len(products_df)} products")
    return products_df


def generate_daily_sales(stores, products):
    start_date = datetime(2023, 1, 1)
    end_date = datetime(2024, 12, 31)
    dates = pd.date_range(start_date, end_date, freq='D')

    records = []
    order_counter = 1

    for date in dates:
        day_of_year = date.timetuple().tm_yday
        month = date.month

        # Seasonality: holiday spike in Nov-Dec, dip in Jan-Feb
        if month in [11, 12]:
            seasonal_mult = 1.6
        elif month in [1, 2]:
            seasonal_mult = 0.7
        elif month in [6, 7]:
            seasonal_mult = 0.85
        else:
            seasonal_mult = 1.0

        # Weekend boost
        weekend_mult = 1.3 if date.weekday() >= 5 else 1.0

        for _, store in stores.iterrows():
            # Store-level variance: some stores are busier
            store_mult = 0.6 + (store['store_id'] % 7) * 0.15

            # INTENTIONAL ANOMALY: Store 13 has zero sales for 3 weeks in March 2024
            if store['store_id'] == 13 and date.month == 3 and date.year == 2024 and date.day <= 21:
                continue

            # How many products sell today at this store
            n_products = np.random.poisson(lam=8)
            n_products = max(1, min(n_products, len(products)))

            selected = products.sample(n=n_products)

            for _, product in selected.iterrows():
                base_units = np.random.poisson(lam=5) + 1
                units = max(1, int(base_units * seasonal_mult * weekend_mult * store_mult))

                discount = np.random.choice([0, 0, 0, 0.05, 0.10, 0.15, 0.20])
                revenue = round(units * product['unit_price'] * (1 - discount), 2)
                profit = round(revenue * np.random.uniform(0.15, 0.40), 2)

                # INTENTIONAL ANOMALY: negative profit on some Electronics in Store 7
                if store['store_id'] == 7 and product['category'] == 'Electronics' and np.random.random() < 0.08:
                    profit = round(-abs(profit) * 1.5, 2)

                # INTENTIONAL ANOMALY: suspiciously high units for one product
                if product['product_id'] == 3 and date == datetime(2024, 6, 15):
                    units = 9999

                records.append({
                    'sale_date': date.strftime('%Y-%m-%d'),
                    'store_id': store['store_id'],
                    'product_id': product['product_id'],
                    'units_sold': units,
                    'revenue': revenue,
                    'discount': discount,
                    'profit': profit,
                    'order_id': f'ORD-{order_counter:08d}'
                })
                order_counter += 1

    # INTENTIONAL ANOMALY: duplicate rows
    dupes = pd.DataFrame(records[:50])
    sales_df = pd.concat([pd.DataFrame(records), dupes], ignore_index=True)

    # INTENTIONAL ANOMALY: some null values in revenue
    null_indices = np.random.choice(len(sales_df), size=30, replace=False)
    sales_df.loc[null_indices, 'revenue'] = np.nan

    sales_df.to_csv(os.path.join(OUTPUT_DIR, 'daily_sales.csv'), index=False)
    print(f"Generated {len(sales_df)} sales records ({len(records)} + {len(dupes)} intentional dupes)")
    print(f"Date range: {start_date.date()} to {end_date.date()}")
    print(f"Intentional anomalies planted:")
    print(f"  - Store 13: zero sales Mar 1-21, 2024")
    print(f"  - Store 7: ~8% negative profit on Electronics")
    print(f"  - Product 3: 9999 units on 2024-06-15")
    print(f"  - 50 duplicate rows")
    print(f"  - 30 null revenue values")
    return sales_df


if __name__ == '__main__':
    print("Generating demand planning data...\n")
    stores = generate_stores()
    products = generate_products()
    sales = generate_daily_sales(stores, products)
    print(f"\nDone. Files saved to {os.path.abspath(OUTPUT_DIR)}/")