import math

import pytest

import primer_codigo as pc


class TestCalcularMinMax:
    def test_returns_min_and_max(self):
        assert pc.calcular_min_max([5, 4, 8, 9, 21], verbose=0) == (4, 21)

    def test_single_element(self):
        assert pc.calcular_min_max([7], verbose=0) == (7, 7)

    def test_handles_negatives(self):
        assert pc.calcular_min_max([-3, -1, -10, 0], verbose=0) == (-10, 0)

    def test_verbose_prints(self, capsys):
        pc.calcular_min_max([1, 2, 3], verbose=1)
        out = capsys.readouterr().out
        assert "Valor Minimo" in out
        assert "Valor Maximo" in out

    def test_empty_list_raises(self):
        with pytest.raises(ValueError):
            pc.calcular_min_max([], verbose=0)


class TestCalcularValoresCentrales:
    def test_mean_and_std(self):
        media, dev_std = pc.calcular_valores_centrales([2, 4, 6], verbose=0)
        assert media == pytest.approx(4.0)
        # population standard deviation (numpy default ddof=0)
        assert dev_std == pytest.approx(math.sqrt(8 / 3))

    def test_constant_list_has_zero_std(self):
        media, dev_std = pc.calcular_valores_centrales([5, 5, 5], verbose=0)
        assert media == pytest.approx(5.0)
        assert dev_std == pytest.approx(0.0)

    def test_verbose_prints(self, capsys):
        pc.calcular_valores_centrales([1, 2, 3], verbose=1)
        out = capsys.readouterr().out
        assert "Media" in out
        assert "Desviación Estandar" in out


class TestCalcularValores:
    def test_returns_full_summary(self):
        suma, min_val, max_val, media, dev_std = pc.calcular_valores(
            [5, 4, 8, 9, 21], verbose=0
        )
        assert suma == 47
        assert min_val == 4
        assert max_val == 21
        assert media == pytest.approx(47 / 5)
        assert dev_std == pytest.approx(
            pc.calcular_valores_centrales([5, 4, 8, 9, 21], verbose=0)[1]
        )

    def test_consistent_with_component_functions(self):
        numbers = [10, 20, 30]
        _, min_val, max_val, _, _ = pc.calcular_valores(numbers, verbose=0)
        assert (min_val, max_val) == pc.calcular_min_max(numbers, verbose=0)
