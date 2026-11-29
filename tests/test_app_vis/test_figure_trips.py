"""Tests for Fig.fig_BarTripSpendByYear in swiss_exp_tracker.app.vis.figure."""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go  # pyright: ignore[reportMissingTypeStubs]
import pytest

from swiss_exp_tracker.app.config import config
from swiss_exp_tracker.app.vis.figure import Fig

cfg = config()

# ---------------------------------------------------------------------------
# Factory helpers
# ---------------------------------------------------------------------------


def _make_trip_row(**overrides: object) -> dict[str, object]:
    """Return a valid pdf_Trips row; each test states only what it varies."""
    base: dict[str, object] = {
        "id": 1,
        "name": "Ibiza Summer",
        "year": 2025,
        "total_chf": 500.0,
        "n_transactions": 3,
    }
    base.update(overrides)
    return base


def _make_df(*rows: dict[str, object]) -> pd.DataFrame:
    """Return a pdf_Trips-shaped DataFrame from factory rows."""
    return pd.DataFrame(list(rows))


def _bar(fig: go.Figure) -> go.Bar:
    """Return the single bar trace of a trip-spend figure."""
    trace = fig.data[0]
    assert isinstance(trace, go.Bar)
    return trace


# ---------------------------------------------------------------------------
# fig_BarTripSpendByYear
# ---------------------------------------------------------------------------


def test_bar_trip_spend_returns_figure_with_trace() -> None:
    """Valid input yields a go.Figure with one bar trace and positive height."""
    fig = Fig().fig_BarTripSpendByYear(_make_df(_make_trip_row()), end_year=2026)
    assert isinstance(fig, go.Figure)
    assert len(fig.data) == 1
    assert fig.layout.height > 0


def test_bar_trip_spend_shows_last_n_years_in_order() -> None:
    """X-axis holds exactly cfg.trip_n_years years ending at end_year, ascending."""
    fig = Fig().fig_BarTripSpendByYear(_make_df(_make_trip_row()), end_year=2026)
    expected = [str(y) for y in range(2026 - cfg.trip_n_years + 1, 2027)]
    assert list(_bar(fig).x) == expected
    assert list(fig.layout.xaxis.categoryarray) == expected


def test_bar_trip_spend_sums_trips_of_same_year() -> None:
    """Two trips in one year are summed into one bar; their count goes to customdata."""
    df = _make_df(
        _make_trip_row(id=1, year=2025, total_chf=300.0),
        _make_trip_row(id=2, year=2025, total_chf=200.0),
    )
    trace = _bar(Fig().fig_BarTripSpendByYear(df, end_year=2026))
    idx = list(trace.x).index("2025")
    assert trace.y[idx] == pytest.approx(500.0)
    assert trace.customdata[idx] == 2


def test_bar_trip_spend_years_without_trips_are_zero() -> None:
    """Years in the window with no trips show a zero bar."""
    trace = _bar(
        Fig().fig_BarTripSpendByYear(_make_df(_make_trip_row()), end_year=2026)
    )
    idx = list(trace.x).index("2020")
    assert trace.y[idx] == pytest.approx(0.0)


def test_bar_trip_spend_ignores_trips_outside_window() -> None:
    """Trips older than the window don't appear and don't affect the y-range."""
    df = _make_df(
        _make_trip_row(id=1, year=2010, total_chf=99_999.0),
        _make_trip_row(id=2, year=2025, total_chf=500.0),
    )
    fig = Fig().fig_BarTripSpendByYear(df, end_year=2026)
    assert "2010" not in list(_bar(fig).x)
    assert fig.layout.yaxis.range[1] < 99_999.0


def test_bar_trip_spend_yaxis_range_end_divisible_by_dtick() -> None:
    """Y-axis range starts at 0 and ends on an exact dtick boundary."""
    df = _make_df(_make_trip_row(total_chf=1_234.0))
    fig = Fig().fig_BarTripSpendByYear(df, end_year=2026)
    d_tick = fig.layout.yaxis.dtick
    assert fig.layout.yaxis.range[0] == pytest.approx(0.0)
    assert fig.layout.yaxis.range[1] % d_tick == pytest.approx(0.0)
    assert fig.layout.yaxis.range[1] >= 1_234.0


def test_bar_trip_spend_empty_window_returns_placeholder() -> None:
    """No trips in the window returns a placeholder figure without data traces."""
    df = _make_df(_make_trip_row(year=2001))
    fig = Fig().fig_BarTripSpendByYear(df, end_year=2026)
    assert isinstance(fig, go.Figure)
    assert len(fig.data) == 0


def test_bar_trip_spend_empty_df_returns_placeholder() -> None:
    """An empty pdf_Trips returns a placeholder figure without data traces."""
    df = pd.DataFrame(columns=["id", "name", "year", "total_chf", "n_transactions"])
    fig = Fig().fig_BarTripSpendByYear(df, end_year=2026)
    assert len(fig.data) == 0
