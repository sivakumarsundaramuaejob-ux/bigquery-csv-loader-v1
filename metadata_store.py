import json
import os
from datetime import datetime, timezone
from functools import lru_cache
from typing import Optional, Sequence
from uuid import uuid4

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    create_engine,
    select,
)
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, declarative_base


DEFAULT_DATABASE_URL = "sqlite:///./pipeline_metadata.db"


Base = declarative_base()


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"

    run_id = Column(String(36), primary_key=True)
    airflow_run_id = Column(String(250))
    status = Column(String(24), nullable=False)
    started_at = Column(DateTime(timezone=True), nullable=False)
    finished_at = Column(DateTime(timezone=True))
    source_files_count = Column(Integer, nullable=False, default=0)
    files_processed = Column(Integer, nullable=False, default=0)
    error_message = Column(Text)


class ValidationResult(Base):
    __tablename__ = "validation_results"

    validation_id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(
        ForeignKey("pipeline_runs.run_id"), nullable=False, index=True
    )
    source_file = Column(String(1024), nullable=False)
    passed = Column(Boolean, nullable=False)
    issues_json = Column(Text, nullable=False, default="[]")
    validated_at = Column(DateTime(timezone=True), nullable=False)


class LineageEdge(Base):
    __tablename__ = "lineage_edges"

    edge_id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(
        ForeignKey("pipeline_runs.run_id"), nullable=False, index=True
    )
    source_asset = Column(String(1024), nullable=False)
    target_asset = Column(String(1024), nullable=False)
    transformation = Column(String(1024), nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False)


class CatalogAsset(Base):
    __tablename__ = "catalog_assets"

    asset_id = Column(String(448), primary_key=True)
    project_id = Column(String(256), nullable=False)
    dataset_id = Column(String(256), nullable=False)
    table_name = Column(String(256), nullable=False)
    description = Column(Text)
    synced_at = Column(DateTime(timezone=True), nullable=False)


class CatalogColumn(Base):
    __tablename__ = "catalog_columns"
    __table_args__ = (
        UniqueConstraint("asset_id", "column_name", name="uq_catalog_asset_column"),
    )

    column_id = Column(Integer, primary_key=True, autoincrement=True)
    asset_id = Column(
        ForeignKey("catalog_assets.asset_id"), nullable=False, index=True
    )
    column_name = Column(String(300), nullable=False)
    data_type = Column(String(64), nullable=False)
    mode = Column(String(32), nullable=False)
    description = Column(Text)
    tags_json = Column(Text, nullable=False, default="[]")


@lru_cache(maxsize=4)
def _engine_for_url(database_url: str) -> Engine:
    return create_engine(database_url, pool_pre_ping=True)


def get_engine(database_url: Optional[str] = None) -> Engine:
    url = database_url or os.environ.get(
        "PIPELINE_METADATA_URL", DEFAULT_DATABASE_URL
    )
    return _engine_for_url(url)


def initialize_metadata_store(engine: Optional[Engine] = None) -> Engine:
    engine = engine or get_engine()
    Base.metadata.create_all(engine)
    return engine


def _session(engine: Optional[Engine] = None) -> Session:
    return Session(initialize_metadata_store(engine))


def start_pipeline_run(
    airflow_run_id: Optional[str], started_at: Optional[datetime] = None
) -> str:
    run_id = str(uuid4())
    with _session() as session:
        session.add(
            PipelineRun(
                run_id=run_id,
                airflow_run_id=airflow_run_id,
                status="running",
                started_at=started_at or datetime.now(timezone.utc),
            )
        )
        session.commit()
    return run_id


def set_source_file_count(run_id: str, count: int) -> None:
    with _session() as session:
        run = session.get(PipelineRun, run_id)
        if run is None:
            raise ValueError(f"Unknown pipeline run: {run_id}")
        run.source_files_count = count
        session.commit()


def record_validation_result(
    run_id: str, source_file: str, passed: bool, issues: Sequence[str] = ()
) -> None:
    with _session() as session:
        session.add(
            ValidationResult(
                run_id=run_id,
                source_file=source_file,
                passed=passed,
                issues_json=json.dumps(list(issues)),
                validated_at=datetime.now(timezone.utc),
            )
        )
        session.commit()


def record_lineage_edge(
    run_id: str, source_asset: str, target_asset: str, transformation: str
) -> None:
    with _session() as session:
        session.add(
            LineageEdge(
                run_id=run_id,
                source_asset=source_asset,
                target_asset=target_asset,
                transformation=transformation,
                created_at=datetime.now(timezone.utc),
            )
        )
        session.commit()


def finish_pipeline_run(
    run_id: str,
    status: str,
    files_processed: int = 0,
    error_message: Optional[str] = None,
) -> None:
    if status not in {"success", "failed"}:
        raise ValueError("Pipeline run status must be success or failed")

    with _session() as session:
        run = session.get(PipelineRun, run_id)
        if run is None:
            raise ValueError(f"Unknown pipeline run: {run_id}")
        run.status = status
        run.finished_at = datetime.now(timezone.utc)
        run.files_processed = files_processed
        run.error_message = error_message
        session.commit()


def sync_catalog_asset(
    project_id: str,
    dataset_id: str,
    table_name: str,
    table_description: Optional[str],
    schema: Sequence[object],
) -> str:
    asset_id = f"bigquery://{project_id}.{dataset_id}.{table_name}"
    with _session() as session:
        asset = session.get(CatalogAsset, asset_id)
        if asset is None:
            asset = CatalogAsset(
                asset_id=asset_id,
                project_id=project_id,
                dataset_id=dataset_id,
                table_name=table_name,
                description=table_description,
                synced_at=datetime.now(timezone.utc),
            )
            session.add(asset)
        else:
            asset.description = asset.description or table_description
            asset.synced_at = datetime.now(timezone.utc)

        schema_fields = {field.name: field for field in schema}
        existing_columns = session.scalars(
            select(CatalogColumn).where(CatalogColumn.asset_id == asset_id)
        ).all()
        for column in existing_columns:
            if column.column_name not in schema_fields:
                session.delete(column)

        for field in schema_fields.values():
            column = session.scalar(
                select(CatalogColumn).where(
                    CatalogColumn.asset_id == asset_id,
                    CatalogColumn.column_name == field.name,
                )
            )
            if column is None:
                session.add(
                    CatalogColumn(
                        asset_id=asset_id,
                        column_name=field.name,
                        data_type=field.field_type,
                        mode=field.mode,
                        description=getattr(field, "description", None),
                        tags_json="[]",
                    )
                )
            else:
                column.data_type = field.field_type
                column.mode = field.mode
                column.description = column.description or getattr(
                    field, "description", None
                )
        session.commit()
    return asset_id


def update_catalog_asset_description(asset_id: str, description: str) -> None:
    with _session() as session:
        asset = session.get(CatalogAsset, asset_id)
        if asset is None:
            raise ValueError(f"Unknown catalog asset: {asset_id}")
        asset.description = description.strip() or None
        session.commit()


def update_catalog_column(
    asset_id: str,
    column_name: str,
    description: str,
    tags: Sequence[str],
) -> None:
    normalized_tags = list(dict.fromkeys(tag.strip() for tag in tags if tag.strip()))
    with _session() as session:
        column = session.scalar(
            select(CatalogColumn).where(
                CatalogColumn.asset_id == asset_id,
                CatalogColumn.column_name == column_name,
            )
        )
        if column is None:
            raise ValueError(f"Unknown catalog column: {asset_id}.{column_name}")
        column.description = description.strip() or None
        column.tags_json = json.dumps(normalized_tags)
        session.commit()


def fetch_dashboard_data() -> dict[str, list[dict[str, object]]]:
    with _session() as session:
        runs = session.scalars(
            select(PipelineRun).order_by(PipelineRun.started_at.desc()).limit(100)
        ).all()
        validations = session.scalars(
            select(ValidationResult)
            .order_by(ValidationResult.validated_at.desc())
            .limit(200)
        ).all()
        edges = session.scalars(
            select(LineageEdge)
            .order_by(LineageEdge.created_at.desc())
            .limit(500)
        ).all()
        assets = session.scalars(
            select(CatalogAsset).order_by(CatalogAsset.asset_id)
        ).all()
        catalog_columns = session.scalars(
            select(CatalogColumn).order_by(
                CatalogColumn.asset_id, CatalogColumn.column_name
            )
        ).all()

        return {
            "runs": [
                {
                    "run_id": run.run_id,
                    "airflow_run_id": run.airflow_run_id,
                    "status": run.status,
                    "started_at": run.started_at,
                    "finished_at": run.finished_at,
                    "source_files_count": run.source_files_count,
                    "files_processed": run.files_processed,
                    "error_message": run.error_message,
                }
                for run in runs
            ],
            "validations": [
                {
                    "run_id": result.run_id,
                    "source_file": result.source_file,
                    "passed": result.passed,
                    "issues": json.loads(result.issues_json),
                    "validated_at": result.validated_at,
                }
                for result in validations
            ],
            "lineage": [
                {
                    "run_id": edge.run_id,
                    "source_asset": edge.source_asset,
                    "target_asset": edge.target_asset,
                    "transformation": edge.transformation,
                    "created_at": edge.created_at,
                }
                for edge in edges
            ],
            "catalog": [
                {
                    "asset_id": asset.asset_id,
                    "project_id": asset.project_id,
                    "dataset_id": asset.dataset_id,
                    "table_name": asset.table_name,
                    "description": asset.description or "",
                    "synced_at": asset.synced_at,
                    "columns": [
                        {
                            "column_name": column.column_name,
                            "data_type": column.data_type,
                            "mode": column.mode,
                            "description": column.description or "",
                            "tags": json.loads(column.tags_json),
                        }
                        for column in catalog_columns
                        if column.asset_id == asset.asset_id
                    ],
                }
                for asset in assets
            ],
        }
