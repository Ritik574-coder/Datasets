"""Create a portable ZIP without caches, learner work or the full source dataset."""
from pathlib import Path
import zipfile

BASE = Path(__file__).resolve().parents[1]
OUT = BASE.parent / 'junior_spark_sql.zip'
EXCLUDE = {'__pycache__', '.ipynb_checkpoints', '.venv', 'work', 'spark-warehouse'}


def main():
    files = sorted(p for p in BASE.rglob('*') if p.is_file() and
                   not EXCLUDE.intersection(p.relative_to(BASE).parts))
    with zipfile.ZipFile(OUT, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
        for path in files:
            archive.write(path, path.relative_to(BASE.parent))
    with zipfile.ZipFile(OUT) as archive:
        assert archive.testzip() is None
        assert sum(name.endswith('.ipynb') for name in archive.namelist()) == 14
        assert 'junior_spark_sql/data/practice_sample.json' in archive.namelist()
        assert 'junior_spark_sql/support/practice_data.py' in archive.namelist()
    print(f'Created and checked {OUT} ({OUT.stat().st_size:,} bytes; {len(files)} files).')


if __name__ == '__main__':
    main()
