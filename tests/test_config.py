from pathlib import Path

import pytest
import yaml

from trendpipe.config import AppConfig, ConfigError, StrategyParams, load_config

REPO_CONFIG = Path(__file__).resolve().parents[1] / "config" / "strategy.yaml"


def test_repo_config_matches_the_spec():
    s = load_config(REPO_CONFIG).strategy
    assert (s.sma_fast, s.sma_slow, s.min_bars, s.vol_window) == (50, 200, 200, 20)
    assert s.max_weight == 0.10
    assert s.cost_bps == 10.0


def test_config_hash_ignores_key_order_and_number_formatting():
    base = load_config(REPO_CONFIG).strategy
    as_dict = base.model_dump()
    reordered = dict(reversed(list(as_dict.items())))
    reordered["cost_bps"] = 10  # int instead of float
    assert StrategyParams.model_validate(reordered).config_hash() == base.config_hash()


def test_config_hash_changes_when_a_parameter_changes():
    base = load_config(REPO_CONFIG).strategy
    changed = base.model_copy(update={"cost_bps": 15.0})
    assert changed.config_hash() != base.config_hash()
    assert len(base.config_hash()) == 64


def test_typo_in_a_key_is_rejected(tmp_path):
    raw = yaml.safe_load(REPO_CONFIG.read_text())
    raw["strategy"]["sma_fst"] = raw["strategy"].pop("sma_fast")
    bad = tmp_path / "bad.yaml"
    bad.write_text(yaml.safe_dump(raw))
    with pytest.raises(ConfigError, match="sma_fst"):
        load_config(bad)


@pytest.mark.parametrize(
    "override, message",
    [({"sma_fast": 200}, "shorter"), ({"min_bars": 150}, "min_bars"), ({"max_weight": 1.5}, "max_weight")],
)
def test_inconsistent_parameters_are_rejected(override, message):
    raw = yaml.safe_load(REPO_CONFIG.read_text())
    raw["strategy"].update(override)
    with pytest.raises(ValueError, match=message):
        AppConfig.model_validate(raw)


def test_missing_config_file_is_a_config_error(tmp_path):
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "nope.yaml")
