"""Raw-data access shared by the four practice notebooks.

CSV values remain strings, including literal null markers. JSON payloads are retained;
malformed records are quarantined without repair. This module supplies ingestion only,
not the exercise transformations, dimensions, identity matches, or financial rules.
"""
from __future__ import annotations
import csv
import json
import os
import re
from pathlib import Path

NULL_MARKERS = frozenset({'', 'null', 'n/a', 'na', 'unknown', '?', '-'})
BUSINESS_START = '2019-01-01'
AS_OF_DATE = '2026-09-15'


def find_dataset(start=None):
    override = os.environ.get('RETAIL_DATASET_ROOT')
    candidates = [Path(override)] if override else []
    base = Path(start or Path.cwd()).resolve()
    for parent in (base, *base.parents, Path(__file__).resolve().parents[2]):
        candidates.extend([parent, parent / 'retail_olap_dirty_dataset'])
    for candidate in candidates:
        if (candidate / 'data' / 'source_a_pos').is_dir() and (candidate / 'docs').is_dir():
            return candidate.resolve()
    raise FileNotFoundError('Set RETAIL_DATASET_ROOT to the folder containing data/ and docs/.')


def manifest(root=None):
    root = Path(root) if root else find_dataset()
    result = {}
    for path in sorted((root / 'data').rglob('*')):
        if path.suffix in {'.csv', '.jsonl'}:
            name = re.sub(r'_\d{4}$', '', path.stem)
            result.setdefault(name, []).append(path)
    return result


def catalog(root=None):
    result = {}
    for name, files in manifest(root).items():
        columns = None
        if files[0].suffix == '.csv':
            with files[0].open(encoding='utf-8', newline='') as handle:
                columns = next(csv.reader(handle))
        result[name] = {'files': len(files), 'format': files[0].suffix, 'columns': columns}
    return result


def _iter_json_records(paths, mode='valid'):
    for path in paths:
        with path.open(encoding='utf-8') as handle:
            for line_no, line in enumerate(handle, 1):
                audit = {'_raw_json': line.rstrip('\r\n'), '_file_path': str(path), '_line_number': line_no}
                if mode == 'raw':
                    yield audit
                    continue
                try:
                    obj = json.loads(line)
                    if not isinstance(obj, dict):
                        raise ValueError('Expected a JSON object')
                except (ValueError, TypeError) as exc:
                    if mode == 'quarantine':
                        yield {**audit, '_parse_error': str(exc)}
                else:
                    if mode == 'valid':
                        yield {**obj, **audit}


class RetailTables:
    """Load local Pandas/Polars tables on first access; no full-data load at startup.

    `tables['ecommerce_orders']` contains nested valid objects plus raw text.
    `tables['ecommerce_orders_raw']` includes every JSON line, including bad lines.
    Use years=[2025] for a smaller debugging subset; default years=None uses all files.
    `tables['ecommerce_orders_quarantine']` contains malformed lines and error text.
    Every returned Polars table is a LazyFrame. CSV scans push projections/filters down.
    JSON tables are parsed eagerly in bounded Python batches, then exposed as LazyFrames.
    """
    def __init__(self, engine, root=None, years=None):
        if engine not in {'pandas', 'polars'}:
            raise ValueError(engine)
        self.engine = engine
        self.root = Path(root) if root else find_dataset()
        self.files = manifest(self.root)
        if years is not None:
            allowed = {str(year) for year in years}
            self.files = {name: [p for p in paths if not re.search(r'_([0-9]{4})$', p.stem) or p.stem[-4:] in allowed] for name, paths in self.files.items()}
            self.files = {name: paths for name, paths in self.files.items() if paths}
        self._cache = {}

    def keys(self):
        return sorted(self.files)

    def clear(self):
        self._cache.clear()

    def __getitem__(self, name):
        if name in self._cache:
            return self._cache[name]
        base = name.removesuffix('_quarantine').removesuffix('_raw')
        if base not in self.files:
            raise KeyError(f'{name}; available: {self.keys()}')
        paths = self.files[base]
        if paths[0].suffix == '.jsonl':
            mode = 'quarantine' if name.endswith('_quarantine') else 'raw' if name.endswith('_raw') else 'valid'
            rows = _iter_json_records(paths, mode)
            if self.engine == 'pandas':
                import pandas as pd
                frame = pd.DataFrame(rows)
                if frame.empty:
                    frame = pd.DataFrame(columns=['_raw_json','_file_path','_line_number','_parse_error'])
            else:
                import polars as pl
                # Batches bound Python-object memory; relaxed struct union preserves optional fields.
                from itertools import islice
                batches = []
                while batch := list(islice(rows, 4000)):
                    batches.append(pl.from_dicts(batch, infer_schema_length=None))
                frame = pl.concat(batches, how='diagonal_relaxed') if batches else pl.DataFrame(schema={'_raw_json':pl.String,'_file_path':pl.String,'_line_number':pl.Int64,'_parse_error':pl.String})
                frame = frame.lazy()
            self._cache[name] = frame
            return frame
        if self.engine == 'pandas':
            import pandas as pd
            frames = []
            for path in paths:
                frame = pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False)
                frame['_file_path'] = str(path)
                frames.append(frame)
            result = pd.concat(frames, ignore_index=True)
        else:
            import polars as pl
            scans = [pl.scan_csv(path, infer_schema=False, try_parse_dates=False,
                                 empty_string_is_null=False)
                     .with_columns(pl.lit(str(path)).alias('_file_path')) for path in paths]
            result = pl.concat(scans, how='vertical')
        self._cache[name] = result
        return result


def iter_pandas_csv(name, root=None, chunksize=50000):
    """Memory-bounded CSV ingestion for chunk/reconciliation exercises."""
    import pandas as pd
    files = manifest(root)
    for path in files[name]:
        if path.suffix != '.csv':
            raise ValueError('This iterator accepts CSV tables only.')
        for chunk in pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False, chunksize=chunksize):
            chunk['_file_path'] = str(path)
            yield chunk


# Explicit JSON schema: strings preserve scalar source representations for exercises.
# __array__ denotes an array and all other dicts denote structs.
ADDRESS = {'country':'string','state':'string','city':'string','postalCode':'string','postal_code':'string'}
ORDER_SHAPE = {
    'order': {
        'order_id':'string','order_date':'string','order_status':'string','channel':'string',
        'customer': {'customer_id':'string','name':'string','contact':{'email':'string','phone':'string'},'address':ADDRESS},
        'items': {'__array__': {'sku':'string','quantity':'string','product':{'name':'string','category':{'department':'string','category':'string'}},'pricing':{'unit_price':'string','discount':'string','tax':'string'}}},
        'order_total_reported':'string','payment':{'method':'string','processor':{'name':'string'},'currency':'string'},
        'promo_code':'string','shipping':{'address':ADDRESS,'tracking':{'carrier':'string','events':{'__array__':{'status':'string','event_time':'string'}}}},
        'source_system':'string','ingestion_timestamp':'string','batch_id':'string'
    },
    '_corrupt_record':'string'
}
CUSTOMER_SHAPE = {'customerId':'string','fullName':'string','emailAddress':'string','contact':{'phone':'string'},'address':ADDRESS,'accountCreatedAt':'string','marketingOptIn':'string','loyaltyTier':'string','sourceSystem':'string','_corrupt_record':'string'}


def _spark_schema(shape):
    from pyspark.sql.types import ArrayType, StringType, StructField, StructType
    if shape == 'string':
        return StringType()
    if '__array__' in shape:
        return ArrayType(_spark_schema(shape['__array__']), containsNull=True)
    return StructType([StructField(k, _spark_schema(v), nullable=True) for k,v in shape.items()])


def load_spark(spark, root=None):
    """Register CSV/raw JSON/valid JSON/quarantine temp views in the active session.

    CSV parsing preserves all values as strings. Spark's CSV parser decodes RFC-style
    quoted cells; source files remain untouched. `_file_path` is the physical path,
    which can disagree with the source's own `source_file` lineage column.
    Spark does not promise input-file row order or expose `_line_number` here.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType
    frames = {}
    for name, paths in manifest(root).items():
        if paths[0].suffix == '.csv':
            with paths[0].open(encoding='utf-8', newline='') as handle:
                headers = next(csv.reader(handle))
            for path in paths[1:]:
                with path.open(encoding='utf-8', newline='') as handle:
                    if next(csv.reader(handle)) != headers:
                        raise ValueError(f'CSV header drift in {path}')
            schema = StructType([StructField(k, StringType(), True) for k in headers])
            frame = (spark.read.schema(schema).option('header', True)
                     .option('multiLine', True).option('escape', '"')
                     .option('nullValue', '\u0000RETAIL_NULL_SENTINEL\u0000')
                     .option('emptyValue', '').option('mode', 'FAILFAST')
                     .csv([str(p) for p in paths]).fillna('')
                     .withColumn('_file_path', F.input_file_name()))
            frame.createOrReplaceTempView(name)
            frames[name] = frame
        else:
            raw = (spark.read.text([str(p) for p in paths])
                   .withColumnRenamed('value','_raw_json')
                   .withColumn('_file_path', F.input_file_name()))
            shape = ORDER_SHAPE if name == 'ecommerce_orders' else CUSTOMER_SHAPE
            parsed = raw.withColumn('_doc', F.from_json('_raw_json', _spark_schema(shape), {
                'mode':'PERMISSIVE', 'columnNameOfCorruptRecord':'_corrupt_record',
                'allowSingleQuotes':'false', 'allowNonNumericNumbers':'false',
                'allowComments':'false', 'allowUnquotedFieldNames':'false',
                'allowNumericLeadingZeros':'false', 'allowBackslashEscapingAnyCharacter':'false'
            }))
            invalid = F.col('_doc').isNull() | F.col('_doc._corrupt_record').isNotNull()
            valid = parsed.filter(~invalid).select('_raw_json','_file_path','_doc.*').drop('_corrupt_record')
            bad = parsed.filter(invalid).select('_raw_json','_file_path',F.col('_doc._corrupt_record').alias('_parse_error'))
            for key, frame in [(name, valid), (name+'_raw',raw), (name+'_quarantine',bad)]:
                frame.createOrReplaceTempView(key)
                frames[key] = frame
    return frames
