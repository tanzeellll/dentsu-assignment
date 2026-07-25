import csv

# --- Configuration for Product Dimensions ---
brands = {
    "E": ("Ergo", "Ergo", "Base Foam", 1.0, 1.0),
    "O": ("Ortho", "Ortho", "Orthopedic Foam", 1.3, 1.35),
    "L": ("Latex", "Latex", "Natural Latex", 1.8, 1.85)
}

widths = {
    30: ("S", "Small"),
    42: ("D", "Double"),
    60: ("Q", "Queen"),
    72: ("K", "King")
}

lengths = [72, 75, 78]

base_cost_per_sq_inch = 1.8
base_price_per_sq_inch = 4.2

dim_products = []

# 1. Generate All 36 Mattress SKUs
for b_code, (b_line, b_name, material, cost_mult, price_mult) in brands.items():
    for w_val, (w_code, w_name) in widths.items():
        for l_val in lengths:
            sku = f"{b_code}{w_code}{l_val}{w_val}"
            area = l_val * w_val
            cost = round(area * base_cost_per_sq_inch * cost_mult, -2)
            price = round(area * base_price_per_sq_inch * price_mult, -2)
            
            dim_products.append([
                sku,
                "Mattress",
                b_line,
                w_name,
                l_val,
                w_val,
                material,
                f"{cost:.2f}",
                f"{price:.2f}"
            ])

# 2. Add 3 Pillow SKUs
pillows = [
    ["P-XSOFT", "Pillow", "Sleep Acc.", "Standard", "", "", "Microfiber", "300.00", "1000.00"],
    ["P-XFIRM", "Pillow", "Sleep Acc.", "Standard", "", "", "Hard Foam", "380.00", "1200.00"],
    ["P-MEM", "Pillow", "Sleep Acc.", "Standard", "", "", "Memory Foam", "450.00", "1500.00"]
]

dim_products.extend(pillows)

# 3. Write to dim_product.csv
headers = [
    "sku", 
    "product_category", 
    "product_line", 
    "size_category", 
    "length_inch", 
    "width_inch", 
    "material_type", 
    "standard_cost", 
    "standard_price"
]

output_filename = "products_local/dim_product.csv"
with open(output_filename, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(headers)
    writer.writerows(dim_products)

print(f"Successfully generated '{output_filename}' with {len(dim_products)} SKUs.")