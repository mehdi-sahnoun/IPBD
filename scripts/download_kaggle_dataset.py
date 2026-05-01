import os
import shutil
import kagglehub

dataset_path = kagglehub.dataset_download("jeffsinsel/nyc-fhvhv-data")
print("Downloaded to:", dataset_path)

src = os.path.join(dataset_path, "taxi_zones")
dst = os.path.join(os.getcwd(), "mapdata")

os.makedirs(dst, exist_ok=True)

for name in os.listdir(src):
    shutil.copy2(os.path.join(src, name), os.path.join(dst, name))

print("Copied taxi_zones files to:", dst)
print("Files:", os.listdir(dst))
