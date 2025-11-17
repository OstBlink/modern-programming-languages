import csv
import random
from pathlib import Path
from collections import defaultdict
from statistics import median, pstdev
from concurrent.futures import ProcessPoolExecutor

def generate_csv_files(
    num_files: int = 5,
    rows_per_file: int = 1000,
    output_dir: str = "data"
):

    output_path = Path(output_dir)
    output_path.mkdir(exist_ok=True)

    categories = ["A", "B", "C", "D"]

    for i in range(1, num_files + 1):
        filename = output_path / f"data_{i}.csv"
        with filename.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["category", "value"])

            for _ in range(rows_per_file):
                cat = random.choice(categories)
                val = random.uniform(0, 100) 
                writer.writerow([cat, f"{val:.6f}"])

        print(f"Сгенерирован файл: {filename}")

def process_file(path: str | Path) -> dict:

    values_by_cat = defaultdict(list)

    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            cat = row["category"]
            val = float(row["value"])
            values_by_cat[cat].append(val)

    stats_by_cat = {}
    for cat, vals in values_by_cat.items():
        if len(vals) == 1:
            stats_by_cat[cat] = {
                "median": vals[0],
                "std": 0.0
            }
        else:
            stats_by_cat[cat] = {
                "median": median(vals),
                "std": pstdev(vals)
            }

    return stats_by_cat


def main():
    generate_csv_files(num_files=5, rows_per_file=1000, output_dir="data")

    data_dir = Path("data")
    csv_files = sorted(data_dir.glob("data_*.csv"))

    with ProcessPoolExecutor() as executor:
        results_per_file = list(executor.map(process_file, csv_files))

    print("\nРезультат по каждому файлу (медиана и стандартное отклонение):\n")
    for filename, stats in zip(csv_files, results_per_file):
        print(f"Файл: {filename.name}")
        print("Категория, медиана, стандартное отклонение")
        for cat in sorted(stats.keys()):
            med = stats[cat]["median"]
            std = stats[cat]["std"]
            print(f"{cat}, {med:.4f}, {std:.4f}")
        print()

    medians_per_category = defaultdict(list)

    for file_stats in results_per_file:
        for cat, stats in file_stats.items():
            medians_per_category[cat].append(stats["median"])

    meta_stats = {}
    for cat, med_list in medians_per_category.items():
        if len(med_list) == 1:
            meta_stats[cat] = {
                "median_of_medians": med_list[0],
                "std_of_medians": 0.0
            }
        else:
            meta_stats[cat] = {
                "median_of_medians": median(med_list),
                "std_of_medians": pstdev(med_list)
            }

    print("Итог: медиана из медиан и стандартное отклонение из медиан по каждой категории:\n")
    print("Категория, медиана медиан, стандартное отклонение медиан")
    for cat in sorted(meta_stats.keys()):
        mom = meta_stats[cat]["median_of_medians"]
        som = meta_stats[cat]["std_of_medians"]
        print(f"{cat}, {mom:.4f}, {som:.4f}")


if __name__ == "__main__":
    main()
