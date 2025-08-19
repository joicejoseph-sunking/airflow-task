from datetime import datetime, timedelta

from collections import defaultdict
from airflow.decorators import dag, task
import os
import requests
import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook


default_args = {
    'owner': 'joice.joseph',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'catchup': False
}

@dag(
    dag_id='daily_inventory_report',
    default_args=default_args,
    tags=['task', 'poc', 'training','products','inventory'],
    description='',
    schedule='0 2 * * *',
    start_date=datetime(2025, 8, 18),
    catchup=False,
)
def daily_inventory_report():
    @task
    def fetch_product_details():
        """Fetching product data from database and saving to CSV"""
        postgres_hook = PostgresHook(postgres_conn_id='postgres_local')
        sql_query = """
                    SELECT 
                        product_id,
                        product_name,
                        stock_quantity
                    FROM products
                    WHERE active = true
                    ORDER BY product_id;
                    """


        df_products = postgres_hook.get_pandas_df(sql_query)
        os.makedirs('/tmp', exist_ok=True)
        csv_path = '/tmp/inventory_details.csv'
        df_products.to_csv(csv_path, index=False)

        print(f"Successfully fetched {len(df_products)} products from database")
        print(f"Products saved to: {csv_path}")

        print("Sample data:")
        print(df_products.head().to_string())

        return csv_path

    @task
    def fetch_orders_from_last_24_hours():
        try:

            """Fetching orders from API for the last 24 hours"""
            print("Fetching orders from last 24 hours from Dummy API")
            response = requests.get("https://dummyjson.com/carts")
            api_response = response.json()

            product_order_quantities = defaultdict(int)

            for order in api_response.get("carts", []):
                for product in order.get("products", []):
                    product_id = product["id"]
                    quantity = product["quantity"]
                    product_order_quantities[product_id] += quantity

            result = dict(product_order_quantities)
            print(f"Total unique products ordered: {len(result)}")
            return result
        except Exception as e:
            print(f"Error fetching orders from last 24 hours | {str(e)}")
            raise

    def generate_summary_statistics(report_path):
        try:
            df_report = pd.read_csv(report_path)

            validation_results = {
                'total_products': len(df_report),
                'products_with_orders': len(df_report[df_report['quantity_ordered_in_last_24hrs'] > 0]),
                'low_stock_products': len(df_report[df_report['low_stock_alert']]),
                'negative_stock_products': len(df_report[df_report['stock_after_orders'] < 0]),
                'total_quantity_ordered': int(df_report['quantity_ordered_in_last_24hrs'].sum()),
                'report_date': df_report['report_date'].iloc[0] if len(df_report) > 0 else None
            }

            print("\n" + "=" * 50)
            print("INVENTORY REPORT SUMMARY")
            print("=" * 50)
            for key, value in validation_results.items():
                print(f"{key.replace('_', ' ').title()}: {value}")

            high_stock_items = df_report[df_report['stock_after_orders'] > 100]
            if not high_stock_items.empty:
                print("\n High Stock Products:")
                print(high_stock_items[['product_id', 'product_name', 'stock_quantity',
                                        'quantity_ordered_in_last_24hrs', 'stock_after_orders']].to_string())

            if validation_results['negative_stock_products'] > 0:
                print("\n CRITICAL ALERT: Products with negative stock detected!")
                negative_stock = df_report[df_report['stock_after_orders'] < 0]
                print("Negative Stock Products:")
                print(negative_stock[['product_id', 'product_name', 'stock_quantity', 'quantity_ordered_in_last_24hrs']].to_string())

            if validation_results['low_stock_products'] > 0:
                print(f"\n Low Stock Alert: {validation_results['low_stock_products']} products with stock < 10")
                low_stock = df_report[df_report['low_stock_alert']]
                print(" Low Stock Products:")
                print(low_stock[['product_id', 'product_name', 'stock_after_orders']].to_string())
            print("\nReport validation completed successfully!")
            return validation_results
        except Exception as e:
            print(f"Error in validation: {str(e)}")
            raise

    @task
    def merge_inventory_orders(inventory_details_path, orders_dict):
        try:
            # Generate df for orders
            orders_list = []
            for product_id, quantity in orders_dict.items():
                orders_list.append({
                    'product_id' : int(product_id),
                    'quantity_ordered_in_last_24hrs' : quantity,
                })

            df_orders = pd.DataFrame(orders_list)
            print("Created orders dataframe")
            print(df_orders.head().to_string())

            # Read data from inventory details csv
            df_inventory = pd.read_csv(inventory_details_path)
            print("Reading inventory data from CSV")
            print(df_inventory.head().to_string())

            # data correction
            df_inventory["product_id"] = df_inventory["product_id"].astype(int)
            df_orders["product_id"] = df_orders["product_id"].astype(int)
            df_orders["quantity_ordered_in_last_24hrs"] = df_orders["quantity_ordered_in_last_24hrs"].fillna(0).astype(int)
            df_inventory["stock_quantity"] = df_inventory["stock_quantity"].fillna(0).astype(int)

            # Merge dfs
            df_report = df_inventory.merge(df_orders, on='product_id', how='left')
            df_report["quantity_ordered_in_last_24hrs"] = df_report["quantity_ordered_in_last_24hrs"].fillna(0).astype(int)
            df_report['stock_after_orders'] = df_report['stock_quantity'] - df_report['quantity_ordered_in_last_24hrs']
            df_report['low_stock_alert'] = df_report['stock_after_orders'] < 10
            df_report['inventory_failure'] = df_report['stock_after_orders'] < 0
            df_report['report_date'] = datetime.now().strftime('%Y-%m-%d')

            df_report = df_report[[
                'product_id',
                'product_name',
                'stock_quantity',
                'quantity_ordered_in_last_24hrs',
                'stock_after_orders',
                'low_stock_alert',
                'inventory_failure',
                'report_date'
            ]]

            df_report['quantity_ordered_in_last_24hrs'] = df_report['quantity_ordered_in_last_24hrs'].fillna(0)
            current_date = datetime.today().strftime('%Y-%m-%d')
            report_path = f'/tmp/report_{current_date}.csv'
            df_report.to_csv(f'/tmp/report_{current_date}.csv', index=False)

            print(f"Successfully created inventory report with {len(df_report)} products")
            print(f" Report saved to: {report_path}")
            print(df_report.head().to_string())
            generate_summary_statistics(report_path)
            return report_path
        except Exception as e:
            print(f"Error merging inventory orders | {str(e)}")
            raise

    file_path = fetch_product_details()
    product_order_dict = fetch_orders_from_last_24_hours()
    merge_inventory_orders(file_path, product_order_dict)


daily_inventory_report()