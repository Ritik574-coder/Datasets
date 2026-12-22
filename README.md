# Datasets

Practice datasets for data engineering, SQL, and messy real-world files. Each folder is a separate dataset.

## Contents

| Folder | What it is |
| --- | --- |
| `Retail_big_data/` | Omnichannel retail OLAP dataset (intentionally messy) plus practice notebooks. See the READMEs below. |
| `DataCamp/` | Small practice tables: athletes, transport, salaries, and nested orders. |
| `Database/` | SQL Server sample backups that fit GitHub’s file size limit. |
| `INDIA/` | Public India reference files (GDP, population, cities, PIN codes). |
| `Highly_Nested_Data/` | Nested order JSON, JSONL, and the generator script. |
| `matchin_data/` | Server utilization and location temperature files, including a large JSON export. |

## READMEs in this repo

- [Retail_big_data/README.md](Retail_big_data/README.md) — retail dataset overview, folder layout, and how to use it.
- [Retail_big_data/retail_olap_dirty_dataset/README.md](Retail_big_data/retail_olap_dirty_dataset/README.md) — source-system package for the dirty OLAP data.
- [Retail_big_data/practice_notebooks/README.md](Retail_big_data/practice_notebooks/README.md) — practice notebooks.
- [Retail_big_data/retail_practice_notebooks/practice_notebooks/README.md](Retail_big_data/retail_practice_notebooks/practice_notebooks/README.md) — second copy of the practice notebooks.

## Files not in git

GitHub blocks files larger than 100 MiB, and one archive only duplicates a folder that is already here:

| File | Why it is not committed |
| --- | --- |
| `Database/AdventureWorks2022.bak` (~200 MB) | Over GitHub’s 100 MiB limit. Download the official backup from the [SQL Server samples releases](https://github.com/Microsoft/sql-server-samples/releases). |
| `Database/WideWorldImporters-Full.bak` (~121 MB) | Over GitHub’s 100 MiB limit. Same Microsoft samples page. |
| `Retail_big_data.zip` (~84 MB) | Zip of the `Retail_big_data/` folder, which is already in the repo. |

`Database/AdventureWorksDW2022.bak` is included. It is just under the limit, so GitHub may warn on push.
