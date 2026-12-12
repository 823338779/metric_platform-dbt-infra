"""Typed projections of dbt project configuration files; vendor extension fields remain lossless."""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from dbt_metricflow_service import constants as strings


class NativeProjection(BaseModel):
    # Vendor-owned objects are open; accessed fields are explicit and validated.
    model_config = ConfigDict(extra=strings.EXTRA_ALLOW, populate_by_name=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)


class NativeProject(NativeProjection):
    name: str | None = None
    profile: str | None = None
    model_paths: list[str] = Field(
        default_factory=lambda: [strings.MODELS_DIRECTORY], alias=strings.DBT_MODEL_PATHS_FIELD
    )
    macro_paths: list[str] = Field(
        default_factory=lambda: [strings.MACROS_DIRECTORY], alias=strings.DBT_MACRO_PATHS_FIELD
    )
    test_paths: list[str] = Field(default_factory=lambda: [strings.TESTS_DIRECTORY], alias=strings.DBT_TEST_PATHS_FIELD)
    analysis_paths: list[str] = Field(
        default_factory=lambda: [strings.ANALYSES_DIRECTORY], alias=strings.DBT_ANALYSIS_PATHS_FIELD
    )
    seed_paths: list[str] = Field(default_factory=lambda: [strings.SEEDS_DIRECTORY], alias=strings.DBT_SEED_PATHS_FIELD)
    snapshot_paths: list[str] = Field(
        default_factory=lambda: [strings.SNAPSHOTS_DIRECTORY], alias=strings.DBT_SNAPSHOT_PATHS_FIELD
    )
    docs_paths: list[str] = Field(
        default_factory=lambda: [strings.MODELS_DIRECTORY], alias=strings.DBT_DOCS_PATHS_FIELD
    )
    asset_paths: list[str] = Field(
        default_factory=lambda: [strings.ASSETS_DIRECTORY], alias=strings.DBT_ASSET_PATHS_FIELD
    )
    target_path: str | None = Field(default=None, alias=strings.DBT_TARGET_PATH_FIELD)
    packages_install_path: str = Field(
        default=strings.DBT_PACKAGES_DIRECTORY, alias=strings.DBT_PACKAGES_INSTALL_PATH_FIELD
    )
    log_path: str = Field(default=strings.LOGS_DIRECTORY, alias=strings.DBT_LOG_PATH_FIELD)

    def resource_paths(self) -> list[str]:
        return [*self.model_paths, *self.macro_paths, *self.test_paths, *self.analysis_paths,
                *self.seed_paths, *self.snapshot_paths, *self.docs_paths, *self.asset_paths]


class NativePackage(NativeProjection):
    local: str | None = None


class NativePackages(NativeProjection):
    packages: list[NativePackage] = Field(default_factory=list)
