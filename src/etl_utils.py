"""Utilidades compartidas para los ETL de llamadas al 123.

Centraliza el acceso a datos (lectura de archivos crudos y guardado de
resultados procesados) que antes estaba duplicado en los distintos scripts.
"""

import logging
import os

import pandas as pd

BUCKET = 'gs://rcortes_bucket_llamadas123'


def build_raw_path(filename):
    """Ruta del archivo crudo dentro del bucket (data/raw)."""
    return os.path.join(BUCKET, "data", "raw", filename)


def build_processed_path(filename):
    """Ruta del archivo procesado dentro del bucket (data/processed)."""
    return os.path.join(BUCKET, "data", "processed", filename)


def read_raw_data(filename):
    """Lee un archivo .csv crudo desde data/raw del bucket.

    Args:
        filename (str): Nombre del archivo dentro de data/raw.

    Returns:
        pandas.DataFrame: Tabla leida del archivo.
    """
    logger = logging.getLogger('read_raw_data')

    filepath = build_raw_path(filename)
    logger.info(f'Reading file: {filepath}')

    data = pd.read_csv(filepath, encoding='latin-1', sep=';')

    logger.info(
        f'La tabla contiene {data.shape[0]} filas y {data.shape[1]} columnas')
    return data


def save_processed_data(df, filename, prefix, destination_table=None,
                        if_exists=None):
    """Guarda un DataFrame en data/processed y, opcionalmente, en BigQuery.

    Args:
        df (pandas.DataFrame): Datos a guardar.
        filename (str): Nombre base del archivo de origen.
        prefix (str): Prefijo para el archivo de salida (p.ej. 'eda_').
        destination_table (str, optional): Tabla destino en BigQuery. Si es
            None no se guarda en BigQuery.
        if_exists (str, optional): Comportamiento de to_gbq cuando la tabla ya
            existe (p.ej. 'append').
    """
    logger = logging.getLogger('save_processed_data')

    out_name = prefix + filename
    out_path = build_processed_path(out_name)
    logger.info(f'Saving file: {out_path}')

    df.to_csv(out_path)

    if destination_table is not None:
        gbq_kwargs = {}
        if if_exists is not None:
            gbq_kwargs['if_exists'] = if_exists
        df.to_gbq(destination_table=destination_table, **gbq_kwargs)
