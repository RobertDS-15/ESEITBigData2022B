from unittest import mock

import pandas as pd
import pytest

import etl_resumen_llamadas as etl


class TestGetSummary:
    def test_counts_unique_values_per_column(self):
        data = pd.DataFrame(
            {
                "A": [1, 1, 2, 3],
                "B": ["x", "x", "x", "y"],
            }
        )
        resumen = etl.get_summary(data)
        assert list(resumen.columns) == ["Count"]
        assert resumen.loc["A", "Count"] == 3
        assert resumen.loc["B", "Count"] == 2

    def test_index_matches_input_columns(self):
        data = pd.DataFrame({"col1": [1], "col2": [2], "col3": [3]})
        resumen = etl.get_summary(data)
        assert list(resumen.index) == ["col1", "col2", "col3"]

    def test_counts_nan_as_unique_value(self):
        data = pd.DataFrame({"A": [1, None, 2]})
        resumen = etl.get_summary(data)
        # unique() keeps NaN, so 1, NaN, 2 -> 3 distinct values
        assert resumen.loc["A", "Count"] == 3


class TestGetData:
    def test_builds_path_and_reads_csv(self):
        fake_df = pd.DataFrame({"col": [1, 2, 3]})
        with mock.patch.object(etl.pd, "read_csv", return_value=fake_df) as read_csv:
            result = etl.get_data("archivo.csv")

        assert result is fake_df
        called_path = read_csv.call_args.args[0]
        assert called_path.endswith("data/raw/archivo.csv")
        assert etl.bucket in called_path
        assert read_csv.call_args.kwargs == {"encoding": "latin-1", "sep": ";"}


class TestSaveData:
    def test_prefixes_filename_and_writes_outputs(self):
        df = mock.MagicMock()
        etl.save_data(df, "julio.csv")

        out_path = df.to_csv.call_args.args[0]
        assert out_path.endswith("data/processed/resumen_julio.csv")
        df.to_gbq.assert_called_once_with(
            destination_table="espbigdataeseit2022.llamadas_123"
        )
