import csv
from datetime import datetime, timedelta
import sys

countries = ['USA', 'UK', 'Germany', 'France', 'Canada', 'Australia', 'India', 'China', 'Japan', 'Brazil']

with open('input10M.csv', 'w', newline='', encoding='utf-8') as f:
    writer = csv.writer(f)
    writer.writerow(['name', 'country', 'assets', 'date', 'valuation'])

    start_date = datetime(1800, 1, 1)
    for i in range(1, 10000001):
        country = countries[(i-1) % 10]
        assets = 1000000 + i * 1000
        date = start_date + timedelta(days=i-1)
        date_str = date.strftime('%Y-%m-%d')
        valuation = assets + 0.5 if i % 2 == 0 else assets
        writer.writerow([f"Company {i}", country, assets, date_str, valuation])

print("Generated input.csv with 10M lines")