import pandas as pd

import main


def rows(*days):
    return [{"date": d, "high": h, "low": l, "volume": v} for d, h, l, v in days]


def test_clean_daily_skips_zero_volume_and_bad_prices():
    stock = main.clean_daily(rows(
        ("2026-01-02", 100, 90, 1000),
        ("2026-01-03", 5, 4, 0),
        ("2026-01-04", 0, 0, 10),
        ("2026-01-05", None, 80, 10),
    ))
    assert stock["Date"].dt.strftime("%Y-%m-%d").tolist() == ["2026-01-02"]


def test_windows_include_first_day():
    today = pd.Timestamp.now().normalize()
    first_day = (today - pd.Timedelta(days=90)).strftime("%Y-%m-%d")
    stock = main.clean_daily(rows(
        (first_day, 900, 800, 1),
        ((today - pd.Timedelta(days=1)).strftime("%Y-%m-%d"), 100, 90, 1),
    ))
    high, low = main.get_90d_price(stock)
    assert high["price"].tolist() == [900]
    assert low["price"].tolist() == [90]


def test_all_time_ignores_suspended_day():
    stock = main.clean_daily(rows(("2026-01-02", 100, 50, 10), ("2026-01-03", 4, 4, 0)))
    _, low = main.get_all_time_price(stock)
    assert low["price"].tolist() == [50]


def test_pre_2020_extremes_are_kept_only_when_more_extreme():
    new = pd.DataFrame([
        {"date": "2020-03-20", "price": 4325, "type": "all_time_low", "symbol": "A"},
        {"date": "2021-01-04", "price": 100, "type": "all_time_high", "symbol": "A"},
        {"date": "2020-03-20", "price": 60, "type": "all_time_low", "symbol": "B"},
    ])
    older = pd.DataFrame([
        {"date": "2004-06-08", "price": 175, "type": "all_time_low", "symbol": "A"},
        {"date": "2001-01-01", "price": 50, "type": "all_time_high", "symbol": "A"},
        {"date": "2004-06-08", "price": 175, "type": "all_time_low", "symbol": "B"},
    ])
    kept = main.keep_older_extremes(new, older)
    assert sorted(zip(kept["symbol"], kept["type"], kept["price"])) == [
        ("A", "all_time_high", 100), ("A", "all_time_low", 175), ("B", "all_time_low", 60)]


def test_split_after_basis_date_adjusts_kept_value():
    # PRDA-like: frozen low 1995, 1:5 split after the basis date, chart low (post-split) 446
    older = pd.DataFrame([{"symbol": "P", "type": "all_time_low", "date": "2018-11-22", "price": 1995}])
    splits = pd.DataFrame([{"symbol": "P", "date": "2026-12-18", "split_ratio": 5.0},
                           {"symbol": "P", "date": "2026-12-19", "split_ratio": 0.0}])
    adjusted = main.adjust_for_splits(older, splits)
    assert adjusted["price"].tolist() == [399]
    new = pd.DataFrame([{"symbol": "P", "type": "all_time_low", "date": "2020-03-20", "price": 446}])
    kept = main.keep_older_extremes(new, adjusted)
    assert kept[["date", "price"]].values.tolist() == [["2018-11-22", 399]]
    assert main.adjust_for_splits(older, splits.iloc[0:0])["price"].tolist() == [1995]


def test_only_splits_applied_to_daily_data_are_used():
    class Query:
        def __init__(self, table):
            self.calls = [("table", table)]
        def __getattr__(self, name):
            def call(*args):
                self.calls.append((name, args))
                return self
            return call
        @property
        def not_(self):
            self.calls.append(("not_", ()))
            return self
        def execute(self):
            return type("R", (), {"data": []})()

    q = Query("idx_stock_split")
    supabase = type("S", (), {"table": lambda self, t: q})()
    assert main.fetch_applied_splits(supabase, "2026-12-09").empty
    assert ("gt", ("date", "2026-12-09")) in q.calls
    assert q.calls[q.calls.index(("not_", ())) + 1] == ("is_", ("applied_on", "null"))
    assert not any(name == "lte" for name, _ in q.calls)


def test_zero_older_extremes_are_dropped():
    older = pd.DataFrame([{"symbol": "K", "type": "all_time_low", "date": "2007-04-17", "price": 0},
                          {"symbol": "H", "type": "all_time_low", "date": "2004-08-19", "price": 1}])
    splits = pd.DataFrame([{"symbol": "H", "date": "2026-12-18", "split_ratio": 5.0}])
    assert main.adjust_for_splits(older, splits).empty
