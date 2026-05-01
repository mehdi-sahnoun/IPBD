import subprocess

# Récupérer toutes les partitions depuis MinIO
result = subprocess.run(
    ["bash", "-c", "~/mc ls local/nyc-fhv/processed/ --recursive | grep '.parquet' | awk '{print $NF}'"],
    capture_output=True, text=True
)

import re
partitions = set()
for line in result.stdout.strip().split('\n'):
    match = re.search(r'pickup_year=(\d+)/pickup_month=(\d+)/platform=(\w+)/', line)
    if match:
        year, month, platform = match.groups()
        partitions.add((int(year), int(month), platform))

print(f"Partitions trouvées: {len(partitions)}")

# Utiliser beeline via Hive pour ajouter les partitions
sql_lines = []
for year, month, platform in sorted(partitions):
    location = f"s3a://nyc-fhv/processed/pickup_year={year}/pickup_month={month}/platform={platform}"
    sql = f"ALTER TABLE nyc.trips ADD PARTITION (pickup_year={year}, pickup_month={month}, platform='{platform}') LOCATION '{location}';"
    sql_lines.append(sql)

# Écrire le script SQL
with open('/tmp/partitions.sql', 'w') as f:
    f.write('\n'.join(sql_lines))

print(f"{len(sql_lines)} partitions à ajouter")
print("Exécution via Hive...")

# Exécuter via Hive Metastore beeline
result = subprocess.run(
    ["docker", "exec", "hive-metastore",
     "/opt/hive/bin/beeline",
     "-u", "jdbc:hive2://",
     "-f", "/tmp/partitions.sql"],
    capture_output=True, text=True
)
print(result.stdout[-500:] if result.stdout else "")
print(result.stderr[-500:] if result.stderr else "")
print("✓ Terminé !")
