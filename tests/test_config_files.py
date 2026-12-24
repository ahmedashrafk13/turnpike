"""The configurations people will copy have to load."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from turnpike.config import Settings

ROOT = Path(__file__).parent.parent


@pytest.mark.parametrize(
    "path",
    [
        "config.example.yaml",
        "deploy/compose/config.yaml",
        "deploy/kind/values.yaml",
        "deploy/aws/values.yaml",
    ],
)
def test_published_config_loads(path: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AZURE_OPENAI_BASE_URL", "https://example.openai.azure.com/openai/v1")
    data = yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))
    Settings.model_validate(data["config"] if "image" in data else data)
