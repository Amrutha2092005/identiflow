from streamlit.testing.v1 import AppTest

from src import pipeline
from src.config import ROOT
from src.generate_events import generate

APP = str(ROOT / "dashboard" / "app.py")


def test_dashboard_explains_what_to_do_without_data(cfg, monkeypatch):
    monkeypatch.setenv("IDENTIFLOW_DATA_DIR", str(cfg.data))
    app = AppTest.from_file(APP, default_timeout=60).run()
    assert not app.exception and "no data yet" in app.info[0].value


def test_dashboard_renders_and_filters(cfg, monkeypatch):
    monkeypatch.setenv("IDENTIFLOW_DATA_DIR", str(cfg.data))
    truth = generate(cfg, events=5000, days=2, end="2026-12-21")
    pipeline.run(cfg)
    app = AppTest.from_file(APP, default_timeout=60).run()
    assert not app.exception
    assert app.metric[0].value == f"{truth['valid_events']:,}"
    app.multiselect[0].select("Bihar").run()
    assert not app.exception
    assert 0 < int(app.metric[0].value.replace(",", "")) < truth["valid_events"]
    app.slider[0].set_range(5, 5).run()
    assert not app.exception and "No events match" in app.warning[0].value
