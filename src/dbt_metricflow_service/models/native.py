"""Typed projections of dbt project configuration files; vendor extension fields remain lossless."""
from __future__ import annotations

from pathlib import Path
from typing import Final

import yaml
from pydantic import BaseModel, ConfigDict, Field, JsonValue

from dbt_metricflow_service import constants as strings

ROOT_PROJECT_FILES: Final[frozenset[str]] = frozenset({
    strings.DBT_PROJECT_FILE,
    "packages.yml",
    "dependencies.yml",
    "package-lock.yml",
    "selectors.yml",
})


class NativeProjection(BaseModel):
    # Vendor-owned objects are open; accessed fields are explicit and validated.
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    def native_details(self) -> dict[str, JsonValue]:
        return self.model_dump(mode="json", by_alias=True, exclude_unset=True)


class NativeProject(NativeProjection):
    name: str | None = None
    profile: str | None = None
    model_paths: list[str] = Field(default_factory=lambda: ["models"], alias="model-paths")
    macro_paths: list[str] = Field(default_factory=lambda: ["macros"], alias="macro-paths")
    test_paths: list[str] = Field(default_factory=lambda: ["tests"], alias="test-paths")
    analysis_paths: list[str] = Field(default_factory=lambda: ["analyses"], alias="analysis-paths")
    seed_paths: list[str] = Field(default_factory=lambda: ["seeds"], alias="seed-paths")
    snapshot_paths: list[str] = Field(default_factory=lambda: ["snapshots"], alias="snapshot-paths")
    docs_paths: list[str] = Field(default_factory=lambda: ["models"], alias="docs-paths")
    asset_paths: list[str] = Field(default_factory=lambda: ["assets"], alias="asset-paths")
    target_path: str | None = Field(default=None, alias="target-path")
    packages_install_path: str = Field(default="dbt_packages", alias="packages-install-path")
    log_path: str = Field(default="logs", alias="log-path")

    def resource_paths(self) -> list[str]:
        return [*self.model_paths, *self.macro_paths, *self.test_paths, *self.analysis_paths,
                *self.seed_paths, *self.snapshot_paths, *self.docs_paths, *self.asset_paths]


class NativePackage(NativeProjection):
    local: str | None = None


class NativePackages(NativeProjection):
    packages: list[NativePackage] = Field(default_factory=list)


def load_dbt_project(project_dir: Path) -> NativeProject:
    """读取并校验工程根目录的 dbt_project.yml。"""
    return NativeProject.model_validate(yaml.safe_load((project_dir / strings.DBT_PROJECT_FILE).read_bytes()))
