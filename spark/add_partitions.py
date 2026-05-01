import subprocess
import re

# Récupérer toutes les partitions depuis MinIO
result = subprocess.run(
    ["bash", "-c", "~/mc ls local/nyc-fhv/processed/ --recursive | grep '.parquet' | awk '{print $NF}'"],
    capture_output=True, text=True
)

# Extraire les combinaisons uniques year/month/platform
partitions = set()
for line in result.stdout.strip().split('\n'):
    match = re.search(r'pickup_year=(\d+)/pickup_month=(\d+)/platform=(\w+)/', line)
    if match:
        year, month, platform = match.groups()
        partitions.add((year, month, platform))

print(f"Partitions trouvées: {len(partitions)}")

# Générer les commandes ALTER TABLE
sql_commands = []
for year, month, platform in sorted(partitions):
    sql = f"ALTER TABLE hive.nyc.trips ADD IF NOT EXISTS PARTITION (pickup_year={year}, pickup_month={month}, platform='{platform}');"
    sql_commands.append(sql)

# Sauvegarder dans un fichier SQL
with open('/tmp/add_partitions.sql', 'w') as f:
    f.write('\n'.join(sql_commands))

print(f"Fichier SQL généré: /tmp/add_partitions.sql")
print("Premières lignes:")
for cmd in sql_commands[:5]:
    print(f"  {cmd}")
