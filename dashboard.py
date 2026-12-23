import json

import pandas as pd
import streamlit as st

from metadata_store import (
    fetch_dashboard_data,
    initialize_metadata_store,
    update_catalog_asset_description,
    update_catalog_column,
)


st.set_page_config(page_title="BigQuery CDC Pipeline Dashboard", layout="wide")
initialize_metadata_store()
data = fetch_dashboard_data()

st.title("BigQuery CDC Pipeline Dashboard")
st.caption("Hourly order CDC runs, validation results, lineage, and catalog.")
if st.button("Refresh data"):
    st.rerun()

runs = data["runs"]
validations = data["validations"]
catalog_assets = data["catalog"]
failed_runs = sum(run["status"] == "failed" for run in runs)
failed_validations = sum(not result["passed"] for result in validations)
successful_runs = sum(run["status"] == "success" for run in runs)

metric_columns = st.columns(4)
metric_columns[0].metric("Recent runs", len(runs))
metric_columns[1].metric("Successful runs", successful_runs)
metric_columns[2].metric("Failed validations", failed_validations)
metric_columns[3].metric("Cataloged tables", len(catalog_assets))

if failed_runs:
    st.warning(f"{failed_runs} of the latest {len(runs)} pipeline runs failed.")

pipeline_tab, validation_tab, lineage_tab, catalog_tab = st.tabs(
    ["Pipeline", "Validation", "Lineage", "Data catalog"]
)

with pipeline_tab:
    st.subheader("Latest pipeline runs")
    if runs:
        run_frame = pd.DataFrame(runs)
        run_frame["started_at"] = run_frame["started_at"].astype(str)
        run_frame["finished_at"] = run_frame["finished_at"].astype(str)
        run_frame = run_frame.rename(columns={"airflow_run_id": "trigger_id"})
        st.dataframe(
            run_frame[
                [
                    "run_id",
                    "started_at",
                    "status",
                    "source_files_count",
                    "files_processed",
                    "trigger_id",
                    "error_message",
                ]
            ],
            width="stretch",
            hide_index=True,
        )
    else:
        st.info("No pipeline runs have been recorded yet.")

with validation_tab:
    st.subheader("CSV validation results")
    if validations:
        validation_frame = pd.DataFrame(
            [
                {
                    "validated_at": str(result["validated_at"]),
                    "source_file": result["source_file"],
                    "passed": result["passed"],
                    "issues": "; ".join(result["issues"]),
                    "run_id": result["run_id"],
                }
                for result in validations
            ]
        )
        st.dataframe(validation_frame, width="stretch", hide_index=True)
    else:
        st.info("No validation results have been recorded yet.")

with lineage_tab:
    st.subheader("Table-level data lineage")
    if data["lineage"]:
        dot_lines = ["digraph {", "rankdir=LR;"]
        for edge in reversed(data["lineage"]):
            source = json.dumps(edge["source_asset"])
            target = json.dumps(edge["target_asset"])
            label = json.dumps(edge["transformation"])
            dot_lines.append(f"{source} -> {target} [label={label}];")
        dot_lines.append("}")
        st.graphviz_chart("\n".join(dot_lines), width="stretch")
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "source": edge["source_asset"],
                        "target": edge["target_asset"],
                        "transformation": edge["transformation"],
                        "run_id": edge["run_id"],
                        "created_at": str(edge["created_at"]),
                    }
                    for edge in data["lineage"]
                ]
            ),
            width="stretch",
            hide_index=True,
        )
    else:
        st.info("Lineage will appear after the first successful CDC file merge.")

with catalog_tab:
    st.subheader("BigQuery data catalog")
    if not catalog_assets:
        st.info("The catalog will sync after a successful CDC run.")
    else:
        search_text = st.text_input(
            "Filter tables", placeholder="Project, dataset, or table"
        )
        matching_assets = [
            asset
            for asset in catalog_assets
            if search_text.casefold() in asset["asset_id"].casefold()
        ]
        if not matching_assets:
            st.info("No catalog tables match that filter.")
        else:
            selected_asset_id = st.selectbox(
                "Catalog table",
                [asset["asset_id"] for asset in matching_assets],
            )
            asset = next(
                asset
                for asset in matching_assets
                if asset["asset_id"] == selected_asset_id
            )
            st.caption(f"Last synced: {asset['synced_at']}")
            with st.form("catalog_metadata"):
                table_description = st.text_area(
                    "Table description", value=asset["description"]
                )
                columns = pd.DataFrame(
                    [
                        {
                            "Column": column["column_name"],
                            "Type": column["data_type"],
                            "Mode": column["mode"],
                            "Description": column["description"] or "",
                            "Tags": ", ".join(column["tags"]),
                        }
                        for column in asset["columns"]
                    ]
                )
                edited_columns = st.data_editor(
                    columns,
                    disabled=["Column", "Type", "Mode"],
                    hide_index=True,
                    width="stretch",
                    key=f"catalog_columns_{selected_asset_id}",
                )
                save_catalog = st.form_submit_button("Save catalog metadata")

            if save_catalog:
                update_catalog_asset_description(
                    selected_asset_id, table_description
                )
                for _, column in edited_columns.iterrows():
                    update_catalog_column(
                        selected_asset_id,
                        column["Column"],
                        (
                            column["Description"]
                            if pd.notna(column["Description"])
                            else ""
                        ),
                        (
                            str(column["Tags"]).split(",")
                            if pd.notna(column["Tags"])
                            else []
                        ),
                    )
                st.success("Catalog descriptions and tags saved.")
                st.rerun()
