from unittest import mock

import pandas as pd
import pytest

import eda_limpieza_de_datos as eda


def build_raw_df(codigos, edades=None):
    """Build a minimal raw-shaped DataFrame accepted by ``get_transform``."""
    n = len(codigos)
    if edades is None:
        edades = [30] * n
    return pd.DataFrame(
        {
            "UNIDAD": ["A"] * n,
            "FECHA_INICIO_DESPLAZAMIENTO-MOVIL": ["2022-08-01"] * n,
            "RECEPCION": ["01/08/2022 10:00"] * n,
            "EDAD": edades,
            "CODIGO DE LOCALIDAD": codigos,
            "CLASIFICACION FINAL": ["x"] * n,
        }
    )


class TestGetTransform:
    def test_maps_codigo_localidad_to_names(self):
        df = build_raw_df([1, 3, 11])
        out = eda.get_transform(df)
        mapping = dict(zip(out["CODIGO_LOCALIDAD"], out["LOCALIDAD"]))
        assert mapping == {1: "Usaquen", 3: "Santa Fe", 11: "Suba"}

    def test_renames_columns(self):
        df = build_raw_df([1])
        out = eda.get_transform(df)
        assert "CODIGO_LOCALIDAD" in out.columns
        assert "CLASIFICACION_FINAL" in out.columns
        assert "CODIGO DE LOCALIDAD" not in out.columns

    def test_drops_rows_with_missing_edad(self):
        df = build_raw_df([1, 2], edades=[30, "SIN_DATO"])
        out = eda.get_transform(df)
        assert list(out["CODIGO_LOCALIDAD"]) == [1]

    def test_unknown_codigo_maps_to_none(self):
        df = build_raw_df([99])
        out = eda.get_transform(df)
        assert out["LOCALIDAD"].iloc[0] is None

    def test_edad_cast_to_int(self):
        df = build_raw_df([1], edades=["45"])
        out = eda.get_transform(df)
        assert out["EDAD"].iloc[0] == 45
        assert str(out["EDAD"].dtype).startswith("int")


class TestGetData:
    def test_builds_path_and_reads_csv(self):
        fake_df = pd.DataFrame({"col": [1]})
        with mock.patch.object(eda.pd, "read_csv", return_value=fake_df) as read_csv:
            result = eda.get_data("agosto.csv")

        assert result is fake_df
        called_path = read_csv.call_args.args[0]
        assert called_path.endswith("data/raw/agosto.csv")
        assert eda.bucket in called_path
        assert read_csv.call_args.kwargs == {"encoding": "latin-1", "sep": ";"}


class TestSaveData:
    def test_prefixes_filename_and_writes_outputs(self):
        df = mock.MagicMock()
        eda.save_data(df, "agosto.csv")

        out_path = df.to_csv.call_args.args[0]
        assert out_path.endswith("data/processed/eda_agosto.csv")
        df.to_gbq.assert_called_once_with(
            destination_table="espbigdataeseit2022_eda.llamadas_123",
            if_exists="append",
        )
