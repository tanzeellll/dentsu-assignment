import csv
import os
import random
import calendar
from datetime import datetime, timedelta

# --- 1. Configuration ---
year = 2026
months_to_generate = [5, 6, 7] # May, June, July
locations = ["MUM", "BLR", "DEL"]
output_dir = "tmp_monthly_local"
os.makedirs(output_dir, exist_ok=True)

# --- 2. Product Master Generation ---
brands = {
    "E": ("Ergo", 1.0, 1.0),
    "O": ("Ortho", 1.3, 1.35),
    "L": ("Latex", 1.8, 1.85)
}
widths = {30: ("S", "Small"), 42: ("D", "Double"), 60: ("Q", "Queen"), 72: ("K", "King")}
lengths = [72, 75, 78]
base_cost_per_sq_inch = 1.8
base_price_per_sq_inch = 4.2

products = []
for b_code, (b_name, cost_mult, price_mult) in brands.items():
    for w_val, (w_code, w_name) in widths.items():
        for l_val in lengths:
            sku = f"{b_code}{w_code}{l_val}{w_val}"
            name = f"{b_name} {w_name} Mattress ({l_val}x{w_val})"
            area = l_val * w_val
            cost = round(area * base_cost_per_sq_inch * cost_mult, -2)
            price = round(area * base_price_per_sq_inch * price_mult, -2)
            products.append({"sku": sku, "name": name, "price": float(price), "cost": float(cost)})

pillows = [
    {"sku": "P-XSOFT", "name": "Extra Soft Microfiber Pillow", "price": 1000.0, "cost": 300.0},
    {"sku": "P-XFIRM", "name": "Extra Firm Ortho Pillow", "price": 1200.0, "cost": 380.0},
    {"sku": "P-MEM", "name": "Memory Foam Pillow", "price": 1500.0, "cost": 450.0}
]
products.extend(pillows)

# --- 3. Customer Profile Generation ---
first_names = ["Rahul", "Priya", "Amit", "Sneha", "Vikas", "Ananya", "Rohan", "Kavita", "Siddharth", "Neha", 
               "Karan", "Pooja", "Rajesh", "Meera", "Arjun", "Divya", "Suresh", "Ritu", "Gaurav", "Shweta"]
last_names = ["Sharma", "Singh", "Patel", "Rao", "Verma", "Gupta", "Nair", "Joshi", "Kulkarni", "Deshmukh", 
              "Chatterjee", "Mehta", "Iyer", "Reddy", "Bhasin"]
localities = [
    ("Bandra West", "400050"), ("Andheri East", "400069"), ("Powai", "400076"),
    ("Whitefield", "560066"), ("Indiranagar", "560038"), ("Koramangala", "560095"),
    ("Lajpat Nagar", "110024"), ("Connaught Place", "110001"), ("Dwarka", "110075")
]

customers = []
for i in range(1, 55):
    cid = f"C-{1000 + i}"
    name = f"{random.choice(first_names)} {random.choice(last_names)}"
    loc, pin = random.choice(localities)
    address = f"{random.randint(101, 999)}, {loc}"
    customers.append((cid, name, address, pin))

# --- Lookups & Globals ---
channels = ["Shopify", "Amazon", "Flipkart"]
couriers = ["Delhivery", "Blue Dart", "Ecom Express"]
order_id_counter = 50000

# --- 4. Unified File Generation Loop ---
for month in months_to_generate:
    # Use the 1st of the month for file naming to match ADF wildcard expression (e.g., *_20260501.csv)
    date_str = f"{year}{month:02d}01"
    
    orders_file = os.path.join(output_dir, f"orders_{date_str}.csv")
    inventory_file = os.path.join(output_dir, f"inventory_{date_str}.csv")
    fulfillment_file = os.path.join(output_dir, f"fulfillment_{date_str}.csv")
    
    # Open all three monthly files concurrently
    with open(orders_file, 'w', newline='') as f_ord, \
         open(inventory_file, 'w', newline='') as f_inv, \
         open(fulfillment_file, 'w', newline='') as f_ful:
         
        ord_writer = csv.writer(f_ord)
        inv_writer = csv.writer(f_inv)
        ful_writer = csv.writer(f_ful)
        
        # Write Headers
        ord_writer.writerow(["order_id", "order_item_id", "order_year", "order_month", "order_day", "customer_id", "customer_name", "shipping_address", "shipping_pincode", "channel", "warehouse", "sku", "product_name", "gross_sales", "product_cost", "discount_percentage", "shipment_mode", "shipment_year", "shipment_month", "shipment_day"])
        inv_writer.writerow(["year_month", "warehouse", "sku", "product_name", "inventory_quantity", "cost_per_unit"])
        ful_writer.writerow(["order_id", "sku", "warehouse", "fulfillment_days", "awb_number", "courier_service"])
        
        days_in_month = calendar.monthrange(year, month)[1]
        
        # A. Generate Inventory Snapshot (1 record per SKU, per location, per month)
        for loc in locations:
            inventory_subset = random.sample(products, k=random.randint(15, 30))
            for prod in inventory_subset:
                qty = random.randint(10, 200)
                
                # Dirty Rule 5: Zero-stock and High-inventory anomalies
                rand_qty_trigger = random.random()
                if rand_qty_trigger < 0.1: qty = 0
                elif rand_qty_trigger < 0.2: qty = random.randint(500, 1000)
                    
                inv_writer.writerow([f"{year}-{month:02d}", loc, prod["sku"], prod["name"], qty, prod["cost"]])
        
        # B. Generate Orders and Fulfillment (Looping through every day of the month)
        for day in range(1, days_in_month + 1):
            current_date = datetime(year, month, day)
            c_year, c_month, c_day = current_date.strftime("%Y"), current_date.strftime("%m"), current_date.strftime("%d")
            
            for loc in locations:
                num_orders = random.randint(10, 25)
                
                for _ in range(num_orders):
                    order_id_counter += 1
                    oid = f"U-{order_id_counter}"
                    customer = random.choice(customers)
                    channel = random.choice(channels)
                    
                    # Dirty Rule 1: Missing order_id
                    if random.random() < 0.05: oid = "" 
                    
                    num_items = random.randint(1, 4)
                    for item_idx in range(1, num_items + 1):
                        prod = random.choice(products)
                        discount = round(random.uniform(0.05, 0.20), 2)
                        
                        # Dirty Rule 2: Invalid/Null discounts
                        rand_discount_trigger = random.random()
                        if rand_discount_trigger < 0.1: discount = -0.10
                        elif rand_discount_trigger < 0.2: discount = ""
                            
                        prod_name = prod["name"]
                        # Dirty Rule 3: Missing product_name
                        if random.random() < 0.05: prod_name = ""
                        
                        ship_date = current_date + timedelta(days=random.randint(1,3))
                        s_year, s_month, s_day = ship_date.strftime("%Y"), ship_date.strftime("%m"), ship_date.strftime("%d")

                        ord_row = [oid, item_idx, c_year, c_month, c_day, customer[0], customer[1], customer[2], customer[3], channel, loc, prod["sku"], prod_name, prod["price"], prod["cost"], discount, "Express", s_year, s_month, s_day]
                        ord_writer.writerow(ord_row)
                        
                        # Dirty Rule 4: Duplicate Deduplication 
                        if random.random() < 0.05 and oid != "":
                            ord_writer.writerow(ord_row)
                            
                        # Directly write fulfillment record mapping to this order item
                        if oid != "":
                            f_days = random.randint(1, 5)
                            # Dirty Rule 6: Outlier Handling (99 days)
                            if random.random() < 0.1: f_days = 99 
                            
                            ful_writer.writerow([oid, prod["sku"], loc, f_days, random.randint(1000000000, 9999999999), random.choice(couriers)])

print(f"Generation complete. 9 unified monthly files created in '{output_dir}'.")