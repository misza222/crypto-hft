"""Registry: sources.yaml + parameters.yaml loaded at startup.

Design section 3.2, POC simplification: the registries are plain config files,
not a database or a service. Adding a source or a parameter is a config change
plus a connector mapping; consumers that have not implemented a parameter never
receive it (capability filtering lives in the serving layer, not built in POC).
"""
from __future__ import annotations

from pathlib import Path

import yaml


class Registry:
    def __init__(self, config_dir: str | Path):
        config_dir = Path(config_dir)
        with open(config_dir / "sources.yaml") as f:
            self.sources = {s["source_id"]: s
                            for s in yaml.safe_load(f)["sources"]}
        with open(config_dir / "parameters.yaml") as f:
            self.parameters = {p["parameter_id"]: p
                               for p in yaml.safe_load(f)["parameters"]}

    def is_registered(self, source_id: str, parameter_id: str) -> bool:
        src = self.sources.get(source_id)
        return (src is not None and src.get("enabled", False)
                and parameter_id in self.parameters
                and parameter_id in src.get("provides_parameters", []))

    def parameter(self, parameter_id: str) -> dict:
        return self.parameters[parameter_id]
