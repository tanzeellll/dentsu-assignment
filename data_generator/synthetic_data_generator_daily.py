import csv
import os
import random
from datetime import datetime, timedelta

# --- Configuration ---
start_date = datetime(2026, 7, 1)
days_to_generate = 7
locations = ["MUM", "BLR", "DEL"]
output_dir = "tmp_local"
os.makedirs(output_dir, exist_ok=True)

# --- 1. Product Master Generation (In-Memory for Fact Tables) ---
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

# --- 2. Customer Profile Generation (50+ Profiles) ---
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

# --- 3. File Generation Loop ---
for i in range(days_to_generate):
    current_date = start_date + timedelta(days=i)
    date_str = current_date.strftime("%Y%m%d")
    year, month, day = current_date.strftime("%Y"), current_date.strftime("%m"), current_date.strftime("%d")

    for loc in locations:
        orders_file = os.path.join(output_dir, f"{loc}_orders_{date_str}.csv")
        inventory_file = os.path.join(output_dir, f"{loc}_inventory_{date_str}.csv")
        fulfillment_file = os.path.join(output_dir, f"{loc}_fulfillment_{date_str}.csv")
        
        daily_orders = [] # Maps fulfillment to valid orders
        
        # --- GENERATE ORDERS ---
        with open(orders_file, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(["order_id", "order_item_id", "order_year", "order_month", "order_day", "customer_id", "customer_name", "shipping_address", "shipping_pincode", "channel", "warehouse", "sku", "product_name", "gross_sales", "product_cost", "discount_percentage", "shipment_mode", "shipment_year", "shipment_month", "shipment_day"])
            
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
                    
                    # Calculate ship day (1-3 days after order)
                    ship_date = current_date + timedelta(days=random.randint(1,3))
                    s_year, s_month, s_day = ship_date.strftime("%Y"), ship_date.strftime("%m"), ship_date.strftime("%d")

                    row = [oid, item_idx, year, month, day, customer[0], customer[1], customer[2], customer[3], channel, loc, prod["sku"], prod_name, prod["price"], prod["cost"], discount, "Express", s_year, s_month, s_day]
                    writer.writerow(row)
                    
                    if oid != "": daily_orders.append((oid, prod["sku"]))
                    
                    # Dirty Rule 4: Duplicate Deduplication (Exact same order_id + item_id)
                    if random.random() < 0.05 and oid != "":
                        writer.writerow(row)

        # --- GENERATE INVENTORY (Monthly snapshot, but created daily for testing) ---
        with open(inventory_file, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(["year_month", "warehouse", "sku", "product_name", "inventory_quantity", "cost_per_unit"])
            
            # Select random subset of products held at this warehouse
            inventory_subset = random.sample(products, k=random.randint(15, 30))
            
            for prod in inventory_subset:
                qty = random.randint(10, 200)
                
                # Dirty Rule 5: Zero-stock and High-inventory anomalies
                rand_qty_trigger = random.random()
                if rand_qty_trigger < 0.1: qty = 0
                elif rand_qty_trigger < 0.2: qty = random.randint(500, 1000)
                    
                writer.writerow([f"{year}-{month}", loc, prod["sku"], prod["name"], qty, prod["cost"]])

        # --- GENERATE FULFILLMENT ---
        with open(fulfillment_file, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(["order_id", "sku", "warehouse", "fulfillment_days", "awb_number", "courier_service"])
            
            for oid, sku in daily_orders:
                f_days = random.randint(1, 5)
                
                # Dirty Rule 6: Outlier Handling (99 days)
                if random.random() < 0.1: f_days = 99 
                    
                writer.writerow([oid, sku, loc, f_days, random.randint(1000000000, 9999999999), random.choice(couriers)])

print(f"Generation complete. 63 files created in '{output_dir}'.")